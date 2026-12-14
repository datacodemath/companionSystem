#!/usr/bin/env python3
"""GitHub App backed repository operations for Codex and Antigravity."""

from __future__ import annotations

import argparse
import base64
from contextlib import contextmanager
from dataclasses import dataclass
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import sys
import tempfile
import time
from typing import Any, Callable, Iterator
from urllib.error import HTTPError, URLError
from urllib.parse import urlparse
from urllib.request import Request, urlopen

from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding, rsa


DEFAULT_APP_ID = 5873687
DEFAULT_OWNER = "datacodemath"
DEFAULT_KEY = Path.home() / ".config/datacodemath/github-app.pem"
API_BASE = "https://api.github.com"
API_VERSION = "2022-11-28"
TOKEN_PATTERN = re.compile(r"(?i)(?:gh[pousr]_[A-Za-z0-9_]{20,}|github_pat_[A-Za-z0-9_]{20,}|Bearer\s+\S+)")
URL_USERINFO = re.compile(r"(?i)(https://)([^/@\s]+@github\.com/)")
SLUG_PATTERN = re.compile(r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$")


class GitHubAppError(RuntimeError):
    pass


class GitOperationError(RuntimeError):
    pass


def sanitize(text: str) -> str:
    text = URL_USERINFO.sub(r"\1[redacted]@github.com/", text)
    return TOKEN_PATTERN.sub("[redacted]", text)


def b64url(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def repo_parts(slug: str) -> tuple[str, str]:
    if not SLUG_PATTERN.fullmatch(slug):
        raise GitHubAppError("Repository must be specified as owner/name")
    owner, name = slug.split("/", 1)
    return owner, name


@dataclass(frozen=True)
class APIResponse:
    data: Any
    headers: Any


class GitHubAPI:
    def __init__(self, opener: Callable[..., Any] | None = None):
        self.opener = opener or urlopen

    def request(self, method: str, path: str, *, auth: str, body: dict | None = None) -> APIResponse:
        headers = {
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": API_VERSION,
            "Authorization": auth,
            "User-Agent": "github-app-git-skill",
        }
        payload = None if body is None else json.dumps(body).encode("utf-8")
        if payload is not None:
            headers["Content-Type"] = "application/json"
        request = Request(API_BASE + path, data=payload, headers=headers, method=method)
        try:
            with self.opener(request, timeout=30) as response:
                raw = response.read()
                result = json.loads(raw) if raw else None
                return APIResponse(result, response.headers)
        except HTTPError as error:
            try:
                payload = json.loads(error.read().decode("utf-8", "replace"))
                detail = payload.get("message", "") if isinstance(payload, dict) else ""
            except Exception:
                detail = ""
            raise GitHubAppError(f"GitHub API {method} {path} returned HTTP {error.code}: {sanitize(str(detail))}") from None
        except (URLError, TimeoutError, OSError) as error:
            raise GitHubAppError(f"GitHub API {method} {path} failed: {sanitize(str(error))}") from None


class GitHubApp:
    """Resolve the App installation dynamically and mint minimally scoped tokens."""

    def __init__(
        self,
        *,
        app_id: int | None = None,
        owner: str | None = None,
        key_path: Path | None = None,
        api: GitHubAPI | None = None,
        clock: Callable[[], float] = time.time,
    ):
        self.app_id = int(app_id or os.environ.get("GITHUB_APP_ID", DEFAULT_APP_ID))
        self.owner = owner or os.environ.get("GITHUB_APP_OWNER", DEFAULT_OWNER)
        self.key_path = Path(key_path or os.environ.get("GITHUB_APP_PRIVATE_KEY", DEFAULT_KEY)).expanduser()
        self.api = api or GitHubAPI()
        self.clock = clock
        self._installation: dict | None = None

    def _jwt(self) -> str:
        try:
            info = self.key_path.stat()
            if not stat.S_ISREG(info.st_mode):
                raise GitHubAppError("GitHub App private key must be a regular file")
            if stat.S_IMODE(info.st_mode) & 0o077:
                raise GitHubAppError("GitHub App private key permissions are too broad; use mode 0600")
            key = serialization.load_pem_private_key(self.key_path.read_bytes(), password=None)
        except GitHubAppError:
            raise
        except Exception as error:
            raise GitHubAppError(f"Could not load GitHub App private key: {type(error).__name__}") from None
        if not isinstance(key, rsa.RSAPrivateKey):
            raise GitHubAppError("GitHub App key must be RSA for RS256 JWT authentication")
        now = int(self.clock())
        header = b64url(json.dumps({"alg": "RS256", "typ": "JWT"}, separators=(",", ":")).encode())
        claims = b64url(json.dumps({"iat": now - 60, "exp": now + 540, "iss": str(self.app_id)}, separators=(",", ":")).encode())
        unsigned = f"{header}.{claims}".encode("ascii")
        signature = key.sign(unsigned, padding.PKCS1v15(), hashes.SHA256())
        return f"{unsigned.decode('ascii')}.{b64url(signature)}"

    def _app_auth(self) -> str:
        return f"Bearer {self._jwt()}"

    def installation(self) -> dict:
        if self._installation is not None:
            return self._installation
        auth = self._app_auth()
        app = self.api.request("GET", "/app", auth=auth).data
        if app.get("id") != self.app_id:
            raise GitHubAppError(f"Configured App ID {self.app_id} authenticated as a different GitHub App")
        url = "/app/installations?per_page=100"
        matches: list[dict] = []
        while url:
            page = self.api.request("GET", url, auth=auth)
            if not isinstance(page.data, list):
                raise GitHubAppError("GitHub App installation list response was malformed")
            matches.extend(i for i in page.data if (i.get("account") or {}).get("login", "").casefold() == self.owner.casefold())
            link = page.headers.get("Link", "") if page.headers else ""
            next_link = re.search(r'<([^>]+)>;\s*rel="next"', link)
            url = next_link.group(1).removeprefix(API_BASE) if next_link else ""
        if len(matches) != 1:
            raise GitHubAppError(f"Expected one {self.owner} installation for App {self.app_id}; GitHub returned {len(matches)}")
        install = matches[0]
        if install.get("target_type") != "Organization":
            raise GitHubAppError(f"The {self.owner} installation is not an organization installation")
        self._installation = install
        return install

    def _token(self, *, repository: str | None, permissions: dict[str, str]) -> dict:
        install = self.installation()
        granted = install.get("permissions") or {}
        for name, level in permissions.items():
            actual = granted.get(name)
            if actual not in ("read", "write") or (level == "write" and actual != "write"):
                raise GitHubAppError(f"Installation lacks required {name}:{level} permission")
        body: dict[str, Any] = {"permissions": permissions}
        if repository:
            body["repositories"] = [repo_parts(repository)[1]]
        response = self.api.request(
            "POST", f"/app/installations/{install['id']}/access_tokens", auth=self._app_auth(), body=body
        ).data
        actual_permissions = response.get("permissions") or {}
        for name, level in permissions.items():
            actual = actual_permissions.get(name)
            if actual not in ("read", "write") or (level == "write" and actual != "write"):
                raise GitHubAppError(f"Minted installation token lacks required {name}:{level} permission")
        if repository:
            accessible = [r.get("full_name", "").casefold() for r in response.get("repositories", [])]
            if repository.casefold() not in accessible:
                raise GitHubAppError(f"Installation token was not scoped to {repository}")
        return response

    def access_repository(self, repository: str, *, contents: str = "read") -> tuple[str, dict, dict]:
        owner, _ = repo_parts(repository)
        if owner.casefold() != self.owner.casefold():
            raise GitHubAppError(f"Repository owner must match configured organization {self.owner}")
        if contents not in ("read", "write"):
            raise GitHubAppError("contents permission must be read or write")
        token = self._token(repository=repository, permissions={"contents": contents})
        data = self.api.request("GET", f"/repos/{repository}", auth=f"Bearer {token['token']}").data
        if data.get("full_name", "").casefold() != repository.casefold():
            raise GitHubAppError("GitHub returned a different repository than requested")
        return token["token"], data, token.get("permissions", {})

    def create_private_repository(self, repository: str, *, description: str = "") -> dict:
        owner, name = repo_parts(repository)
        if owner.casefold() != self.owner.casefold():
            raise GitHubAppError(f"Repository owner must match configured organization {self.owner}")
        creation_permission = self._repository_creation_permission()
        token = self._token(repository=None, permissions=creation_permission)
        auth = f"Bearer {token['token']}"
        try:
            existing = self.api.request("GET", f"/repos/{repository}", auth=auth).data
        except GitHubAppError as error:
            if "HTTP 404" not in str(error):
                raise
        else:
            if existing.get("private") is not True:
                raise GitHubAppError(f"{repository} already exists and is not private; refusing to change visibility")
            return {"created": False, "repository": existing}
        created = self.api.request(
            "POST", f"/orgs/{owner}/repos", auth=auth,
            body={"name": name, "private": True, "description": description},
        ).data
        if created.get("private") is not True or created.get("full_name", "").casefold() != repository.casefold():
            raise GitHubAppError("GitHub did not create the requested private organization repository")
        return {"created": True, "repository": created}

    def _repository_creation_permission(self) -> dict[str, str]:
        granted = (self.installation().get("permissions") or {})
        if granted.get("repository_creation") == "write":
            return {"repository_creation": "write"}
        if granted.get("administration") == "write":
            return {"administration": "write"}
        raise GitHubAppError("Installation lacks repository_creation:write (or administration:write) permission")

    def check_repository_creation_access(self) -> dict:
        install = self.installation()
        requested = self._repository_creation_permission()
        token = self._token(repository=None, permissions=requested)
        return {"installation_id": install["id"], "permissions": token.get("permissions", {})}


class GitCredentialSession:
    """Expose a short-lived token to Git through askpass; delete all temp files on exit."""

    def __init__(self, token: str, askpass_script: Path):
        self.token = token
        self.askpass_script = askpass_script
        self._temp: tempfile.TemporaryDirectory | None = None
        self.token_path: Path | None = None

    def __enter__(self) -> dict[str, str]:
        self._temp = tempfile.TemporaryDirectory(prefix="ghappgit-session-")
        try:
            os.chmod(self._temp.name, 0o700)
            self.token_path = Path(self._temp.name) / "token"
            fd = os.open(self.token_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            with os.fdopen(fd, "w", encoding="ascii") as stream:
                stream.write(self.token)
            env = os.environ.copy()
            for key in ("GH_TOKEN", "GITHUB_TOKEN", "GITHUB_APP_TOKEN", "GIT_TRACE", "GIT_TRACE_CURL", "GIT_CURL_VERBOSE"):
                env.pop(key, None)
            env.update({
                "GIT_ASKPASS": str(self.askpass_script),
                "GIT_ASKPASS_REQUIRE": "force",
                "GITHUB_APP_TOKEN_FILE": str(self.token_path),
                "GIT_TERMINAL_PROMPT": "0",
                "GIT_CONFIG_COUNT": "1",
                "GIT_CONFIG_KEY_0": "credential.helper",
                "GIT_CONFIG_VALUE_0": "",
            })
            return env
        except Exception:
            self._temp.cleanup()
            self._temp = None
            self.token_path = None
            raise

    def __exit__(self, exc_type, exc, tb) -> None:
        if self._temp is not None:
            self._temp.cleanup()
            self._temp = None
            self.token_path = None


def askpass_response(prompt: str, token: str) -> str:
    return "x-access-token" if "username" in prompt.casefold() else token


def run_git(args: list[str], *, cwd: Path | None = None, env: dict[str, str] | None = None) -> str:
    try:
        result = subprocess.run(["git", *args], cwd=cwd, env=env, text=True, capture_output=True, check=False)
    except OSError as error:
        raise GitOperationError(f"Could not execute Git: {sanitize(str(error))}") from None
    if result.returncode:
        detail = sanitize((result.stderr or result.stdout).strip())
        raise GitOperationError(f"git {' '.join(args[:3])} failed ({result.returncode}): {detail}")
    return result.stdout.strip()


def expected_url(repository: str) -> str:
    repo_parts(repository)
    return f"https://github.com/{repository}.git"


def verify_origin(path: Path, repository: str, git: Callable[..., str] = run_git) -> str:
    actual = git(["remote", "get-url", "origin"], cwd=path)
    parsed = urlparse(actual)
    if parsed.scheme != "https" or parsed.hostname != "github.com" or parsed.username or parsed.password:
        raise GitOperationError("origin must be a credential-free HTTPS GitHub URL")
    normalized = actual.removesuffix(".git").rstrip("/").casefold()
    if normalized != expected_url(repository).removesuffix(".git").casefold():
        raise GitOperationError("origin does not match the requested repository")
    return actual


class GitOperations:
    def __init__(self, app: GitHubApp, *, askpass_script: Path, git_runner: Callable[..., str] = run_git):
        self.app = app
        self.askpass_script = askpass_script
        self.git = git_runner

    def configure_origin(self, repository: str, path: Path) -> str:
        token, _, _ = self.app.access_repository(repository, contents="read")
        url = expected_url(repository)
        existing = self.git(["remote", "get-url", "origin"], cwd=path) if self._has_origin(path) else ""
        if existing:
            return verify_origin(path, repository, self.git)
        self.git(["remote", "add", "origin", url], cwd=path)
        return url

    def _has_origin(self, path: Path) -> bool:
        try:
            self.git(["remote", "get-url", "origin"], cwd=path)
            return True
        except GitOperationError:
            return False

    def clone(self, repository: str, destination: Path) -> str:
        if destination.exists():
            raise GitOperationError("Clone destination already exists; refusing to overwrite it")
        token, _, _ = self.app.access_repository(repository, contents="read")
        with GitCredentialSession(token, self.askpass_script) as env:
            self.git(["clone", expected_url(repository), str(destination)], env=env)
        return str(destination)

    def fetch(self, repository: str, path: Path) -> str:
        token, _, _ = self.app.access_repository(repository, contents="read")
        verify_origin(path, repository, self.git)
        with GitCredentialSession(token, self.askpass_script) as env:
            return self.git(["fetch", "origin"], cwd=path, env=env)

    def pull(self, repository: str, path: Path, branch: str | None = None) -> str:
        ensure_clean(self.git, path)
        token, _, _ = self.app.access_repository(repository, contents="read")
        verify_origin(path, repository, self.git)
        current = self.git(["branch", "--show-current"], cwd=path)
        branch = branch or current
        if branch != current:
            raise GitOperationError("Pull branch must be the currently checked-out branch")
        with GitCredentialSession(token, self.askpass_script) as env:
            return self.git(["pull", "--ff-only", "origin", branch], cwd=path, env=env)

    def push(self, repository: str, path: Path, branch: str | None = None) -> str:
        token, _, _ = self.app.access_repository(repository, contents="write")
        verify_origin(path, repository, self.git)
        branch = branch or self.git(["branch", "--show-current"], cwd=path)
        self.git(["show-ref", "--verify", f"refs/heads/{branch}"], cwd=path)
        with GitCredentialSession(token, self.askpass_script) as env:
            return self.git(["push", "--set-upstream", "origin", branch], cwd=path, env=env)

    def create_branch(self, repository: str, path: Path, name: str, base: str | None = None) -> str:
        ensure_clean(self.git, path)
        verify_origin(path, repository, self.git)
        if name in {"main", "master", "production", "release"}:
            raise GitOperationError("Choose a working branch name; protected branch names are not valid new branches")
        self.git(["check-ref-format", "--branch", name], cwd=path)
        args = ["switch", "-c", name]
        if base:
            args.append(base)
        return self.git(args, cwd=path)

    def verify(self, repository: str, path: Path | None = None, branch: str | None = None) -> dict:
        token, metadata, permissions = self.app.access_repository(repository, contents="read")
        branch = branch or metadata.get("default_branch") or "main"
        remote_sha = None
        local_sha = None
        local_paths: list[str] | None = None
        if path:
            verify_origin(path, repository, self.git)
            with GitCredentialSession(token, self.askpass_script) as env:
                self.git(["fetch", "origin", branch], cwd=path, env=env)
            remote_sha = self.git(["rev-parse", f"refs/remotes/origin/{branch}"], cwd=path)
            local_sha = self.git(["rev-parse", "HEAD"], cwd=path)
            local_paths = self.git(["ls-tree", "-r", "--name-only", local_sha], cwd=path).splitlines()
        commit = self.app.api.request("GET", f"/repos/{repository}/commits/{branch}", auth=f"Bearer {token}").data
        remote_sha = remote_sha or commit.get("sha")
        tree_sha = commit.get("commit", {}).get("tree", {}).get("sha")
        if not tree_sha:
            raise GitHubAppError("GitHub commit response did not include a tree SHA")
        tree = self.app.api.request("GET", f"/repos/{repository}/git/trees/{tree_sha}?recursive=1", auth=f"Bearer {token}").data
        if tree.get("truncated"):
            raise GitHubAppError("GitHub tree response was truncated; refusing an incomplete contents verification")
        remote_paths = sorted(item["path"] for item in tree.get("tree", []) if item.get("type") == "blob")
        result = {
            "repository": repository,
            "private": metadata.get("private") is True,
            "default_branch": metadata.get("default_branch"),
            "branch": branch,
            "remote_sha": remote_sha,
            "local_sha": local_sha,
            "commit_matches": (local_sha == remote_sha) if local_sha else None,
            "remote_file_count": len(remote_paths),
            "remote_paths": remote_paths,
            "local_tree_matches": sorted(local_paths) == remote_paths if local_paths is not None else None,
            "permissions": permissions,
        }
        return result


def ensure_clean(git: Callable[..., str], path: Path) -> None:
    status = git(["status", "--porcelain"], cwd=path)
    if status:
        raise GitOperationError("Working tree has uncommitted changes; refusing to pull or switch branches")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Use the datacodemath-ai GitHub App for credential-safe HTTPS Git")
    parser.add_argument("--app-id", type=int, default=None)
    parser.add_argument("--owner", default=None)
    parser.add_argument("--key", type=Path, default=None)
    sub = parser.add_subparsers(dest="command", required=True)
    auth = sub.add_parser("auth-check", help="Resolve the App installation and check repo-scoped token permissions")
    auth.add_argument("repository")
    auth_scope = auth.add_mutually_exclusive_group()
    auth_scope.add_argument("--write", action="store_true")
    auth_scope.add_argument("--repo-create", action="store_true", help="Check repo-creation permission without creating a repository")
    create = sub.add_parser("repo-create", help="Create a private organization repository (requires repository_creation:write or administration:write)")
    create.add_argument("repository")
    create.add_argument("--description", default="")
    clone = sub.add_parser("clone", help="Clone a private repository over HTTPS")
    clone.add_argument("repository")
    clone.add_argument("destination", type=Path, nargs="?")
    for name, help_text in (("origin", "Add origin only when absent"), ("fetch", "Fetch the requested repository"), ("pull", "Fast-forward-only pull; refuses dirty worktrees"), ("push", "Push a local branch without force")):
        command = sub.add_parser(name, help=help_text)
        command.add_argument("repository")
        command.add_argument("--path", type=Path, default=Path.cwd())
        if name in ("pull", "push"):
            command.add_argument("--branch")
    branch = sub.add_parser("branch-create", help="Create a local working branch from a base ref")
    branch.add_argument("repository")
    branch.add_argument("name")
    branch.add_argument("--path", type=Path, default=Path.cwd())
    branch.add_argument("--base")
    publish = sub.add_parser("branch-publish", help="Publish an existing local branch without force")
    publish.add_argument("repository")
    publish.add_argument("name")
    publish.add_argument("--path", type=Path, default=Path.cwd())
    verify = sub.add_parser("verify", help="Verify privacy, branch SHA, and recursive repository contents")
    verify.add_argument("repository")
    verify.add_argument("--path", type=Path)
    verify.add_argument("--branch")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    app = GitHubApp(app_id=args.app_id, owner=args.owner, key_path=args.key)
    try:
        if args.command == "auth-check":
            if args.repo_create:
                check = app.check_repository_creation_access()
                print(json.dumps({"app_id": app.app_id, "owner": app.owner, "installation_id": check["installation_id"], "repository": args.repository, "repository_creation_check": True, "permissions": check["permissions"]}, sort_keys=True))
            else:
                token, repo, permissions = app.access_repository(args.repository, contents="write" if args.write else "read")
                install = app.installation()
                print(json.dumps({"app_id": app.app_id, "owner": app.owner, "installation_id": install["id"], "repository": args.repository, "private": repo.get("private"), "permissions": permissions, "installation_permissions": install.get("permissions", {})}, sort_keys=True))
        elif args.command == "repo-create":
            result = app.create_private_repository(args.repository, description=args.description)
            print(json.dumps({"created": result["created"], "repository": result["repository"].get("full_name"), "private": result["repository"].get("private")}, sort_keys=True))
        else:
            operations = GitOperations(app, askpass_script=Path(__file__).with_name("git_askpass.py"))
            if args.command == "clone":
                destination = args.destination or Path(repo_parts(args.repository)[1])
                print(operations.clone(args.repository, destination))
            elif args.command == "origin":
                print(operations.configure_origin(args.repository, args.path))
            elif args.command == "fetch":
                print(operations.fetch(args.repository, args.path))
            elif args.command == "pull":
                print(operations.pull(args.repository, args.path, args.branch))
            elif args.command in ("push", "branch-publish"):
                branch = getattr(args, "branch", None) or getattr(args, "name", None)
                print(operations.push(args.repository, args.path, branch))
            elif args.command == "branch-create":
                print(operations.create_branch(args.repository, args.path, args.name, args.base))
            elif args.command == "verify":
                result = operations.verify(args.repository, args.path, args.branch)
                print(json.dumps(result, sort_keys=True))
                if not result["private"] or result["commit_matches"] is False or result["local_tree_matches"] is False:
                    return 2
        return 0
    except (GitHubAppError, GitOperationError) as error:
        print(f"github-app-git: {sanitize(str(error))}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
