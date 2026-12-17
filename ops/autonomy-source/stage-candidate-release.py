"""Assemble and verify an offline release from four explicitly pinned Git sources."""

import argparse
import gzip
import hashlib
import json
import re
import shutil
import stat
import subprocess
import tarfile
from pathlib import Path, PurePosixPath

MANIFEST = "release-manifest.json"
VPS_SOURCE = "source/task-system"
ROLES = {
    "gateway": ("app", ("profile_os", "ops"), (
        "profile_os/autonomy_pilot.py", "ops/autonomy-pilot/requirements.lock",
    )),
    "vps-executor-source": (VPS_SOURCE, (), (
        "io_models.py", "vendor/task-system-executor/executor_slice_01/contracts.py",
    )),
    "worker": ("source/worker", (), (
        "autonomy_worker_runtime.py", "io_models.py",
    )),
    "trusted-executor": ("source/trusted-executor", (), (
        "codex_executor_service.py", "codex_container_execution.py",
        "systemd/autonomy-v1-turn-broker.socket",
    )),
}
MODES = {b"100644": 0o644, b"100755": 0o755}


def git_command(repo, *args):
    return ["git", "--no-replace-objects", "-C", repo, *args]


def git(repo, *args):
    return subprocess.check_output(git_command(repo, *args))


def pinned_tree(role, repo, revision):
    if not re.fullmatch(r"[0-9a-f]{40}", revision):
        raise ValueError(f"{role}: expected a full lowercase Git commit SHA")
    if git(repo, "cat-file", "-t", revision).strip() != b"commit":
        raise ValueError(f"{role}: {revision} does not name a commit object")
    _, paths, required = ROLES[role]
    tree = git(repo, "rev-parse", f"{revision}^{{tree}}").strip().decode("ascii")
    entries = git(repo, "ls-tree", "-r", "-z", revision, "--", *paths)
    files = {}
    for entry in entries.split(b"\0")[:-1]:
        info, name = entry.split(b"\t", 1)
        mode, kind, oid = info.split()
        name = name.decode("utf-8")
        path = PurePosixPath(name)
        if path.is_absolute() or ".." in path.parts or path.as_posix() != name:
            raise ValueError(f"{role}: unsafe Git path {name!r}")
        if kind != b"blob" or mode not in MODES:
            raise ValueError(f"{role}: unsupported Git entry {name!r}")
        files[name] = (MODES[mode], oid.decode("ascii"))
    missing = set(required) - files.keys()
    if missing:
        raise ValueError(f"{role}: pinned tree lacks {', '.join(sorted(missing))}")
    return tree, files


def write_archive(repo, revision, archive, paths):
    command = git_command(repo, "-c", "tar.umask=0022", "archive", "--format=tar",
                          revision, "--", *paths)
    with subprocess.Popen(command, stdout=subprocess.PIPE) as process:
        with gzip.GzipFile(filename="", mode="wb", fileobj=archive, mtime=0) as compressed:
            shutil.copyfileobj(process.stdout, compressed)
        if process.wait():
            raise subprocess.CalledProcessError(process.returncode, command)


def extract_pinned_archive(role, archive, destination, pinned_files):
    remaining = pinned_files.copy()
    with tarfile.open(archive, "r:gz") as source:
        for member in source:
            if member.isdir():
                continue
            if not member.isfile() or member.name not in remaining:
                raise ValueError(f"{role}: unexpected archive entry {member.name!r}")
            mode, oid = remaining.pop(member.name)
            with source.extractfile(member) as content:
                data = content.read()
            blob = hashlib.sha1(f"blob {len(data)}\0".encode("ascii") + data,
                                usedforsecurity=False).hexdigest()
            if blob != oid or member.mode != mode:
                raise ValueError(f"{role}: archive differs from Git tree at {member.name!r}")
            target = destination / member.name
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(data)
            target.chmod(mode)
    if remaining:
        raise ValueError(f"{role}: archive omitted pinned paths: {', '.join(sorted(remaining))}")


def sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def inventory(root):
    entries = {}

    def visit(directory):
        for path in directory.iterdir():
            if path == root / MANIFEST:
                continue
            relative = path.relative_to(root).as_posix()
            mode = path.lstat().st_mode
            if stat.S_ISDIR(mode):
                entries[relative] = {"type": "directory"}
                visit(path)
            elif stat.S_ISREG(mode):
                entries[relative] = {
                    "type": "file",
                    "mode": f"{stat.S_IMODE(mode):04o}",
                    "sha256": sha256(path),
                }
            else:
                raise ValueError(f"unexpected file type: {relative}")
    visit(root)
    return entries


def check_paired_revisions(root, manifest):
    # The gateway pin owns the split-permission contract. Historical gateways
    # without this file remain reconstructible with their original manifests.
    path = root / "app/ops/autonomy-source/paired-revisions.json"
    if not path.exists():
        return
    required = json.loads(path.read_bytes())
    if not isinstance(required, dict) or set(required) != {"worker", "trusted-executor"}:
        raise ValueError("invalid paired revisions")
    for role, pin in required.items():
        if (not isinstance(pin, str) or not re.fullmatch(r"[0-9a-f]{40}", pin)
                or manifest["roles"][role]["commit"] != pin):
            raise ValueError(f"{role}: incompatible with gateway paired revisions")


def verify(root, expected_digest):
    if not re.fullmatch(r"[0-9a-f]{64}", expected_digest):
        raise ValueError("expected a full lowercase manifest SHA-256")
    manifest = root / MANIFEST
    if not stat.S_ISDIR(root.lstat().st_mode) or not stat.S_ISREG(manifest.lstat().st_mode):
        raise ValueError("release directory and manifest must not be symlinks")
    encoded = manifest.read_bytes()
    if hashlib.sha256(encoded).hexdigest() != expected_digest:
        raise ValueError("manifest SHA-256 mismatch")
    expected = json.loads(encoded)
    if not isinstance(expected, dict) or expected.get("version") != 1:
        raise ValueError("unsupported release manifest version")
    expected_entries = expected.get("entries")
    if not isinstance(expected_entries, dict):
        raise ValueError("invalid release manifest entries")
    actual_entries = inventory(root)
    for path in sorted(actual_entries.keys() | expected_entries.keys()):
        if actual_entries.get(path) != expected_entries.get(path):
            raise ValueError(f"release integrity mismatch: {path}")
    check_paired_revisions(root, expected)


def stage(output, pins):
    trees = {role: pinned_tree(role, *pin) for role, pin in pins.items()}
    manifest = {"version": 1, "AUTONOMY_EXECUTOR_SOURCE": VPS_SOURCE, "roles": {}}
    output.mkdir()
    try:
        (output / "archives").mkdir()
        for role, (repo, revision) in pins.items():
            destination, paths, _ = ROLES[role]
            tree, files = trees[role]
            archive = f"archives/{role}.tar.gz"
            with (output / archive).open("wb") as stream:
                write_archive(repo, revision, stream, paths)
            (output / archive).chmod(0o644)
            extract_pinned_archive(role, output / archive, output / destination, files)
            manifest["roles"][role] = {
                "commit": revision, "tree": tree, "directory": destination, "archive": archive,
            }
        manifest["entries"] = inventory(output)
        encoded = (json.dumps(manifest, indent=2, sort_keys=True) + "\n").encode("utf-8")
        (output / MANIFEST).write_bytes(encoded)
        (output / MANIFEST).chmod(0o644)
        digest = hashlib.sha256(encoded).hexdigest()
        verify(output, digest)
    except BaseException:
        shutil.rmtree(output)
        raise
    print(f"{digest}  {MANIFEST}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    assemble = commands.add_parser("stage", help="assemble a new offline candidate directory")
    for role in ROLES:
        assemble.add_argument(f"--{role}", nargs=2, required=True, metavar=("CHECKOUT", "COMMIT"))
    assemble.add_argument("--output", type=Path, required=True)
    check = commands.add_parser("verify", help="verify against a separately recorded manifest digest")
    check.add_argument("directory", type=Path)
    check.add_argument("manifest_sha256")
    args = parser.parse_args()
    try:
        if args.command == "stage":
            stage(args.output, {role: getattr(args, role.replace("-", "_")) for role in ROLES})
        else:
            verify(args.directory, args.manifest_sha256)
            print("Release integrity verified")
    except (OSError, ValueError, subprocess.CalledProcessError, tarfile.TarError) as error:
        parser.exit(1, f"{error}\n")


if __name__ == "__main__":
    main()
