"""Coordinated cutover with an explicit release manifest and control adapter."""
import argparse
from dataclasses import dataclass
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import signal
import stat
import subprocess
import tempfile


ROLES = ("gateway", "worker", "executor", "vps_dependency")
FILES = ("worker_env", "agent_dropin", "coordinator_dropin", "executor_dropin",
         "broker_service", "broker_socket", "broker_ca")
UNITS = ("gateway", "broker_socket", "broker_service", "executor", "coordinator", "agent")
STOP_ORDER = ("agent", "coordinator", "executor", "broker_socket", "broker_service", "gateway")


def require(condition, message):
    if not condition:
        raise ValueError(message)


def exact_keys(value, keys):
    require(isinstance(value, dict) and value.keys() == set(keys),
            f"Expected keys: {', '.join(keys)}")


def absolute(value):
    path = Path(value)
    require(path.is_absolute() and ".." not in path.parts, "Expected an absolute normalized path")
    return path


def digest(body):
    return hashlib.sha256(body).hexdigest()


def git(path, *args):
    return subprocess.check_output(["git", "-C", str(path), *args], timeout=30, text=True).strip()


def verify_roles(roles):
    exact_keys(roles, ROLES)
    paths = {}
    for role, record in roles.items():
        exact_keys(record, ("path", "pin", "ref"))
        path = absolute(record["path"]).resolve(strict=True)
        pin = record["pin"]
        ref = record["ref"]
        require(re.fullmatch(r"[0-9a-f]{40}", pin) and ref.startswith("refs/remotes/"),
                f"{role}: expected full commit and verified remote-tracking ref")
        require(Path(git(path, "rev-parse", "--show-toplevel")) == path and
                git(path, "rev-parse", "HEAD") == pin and
                git(path, "rev-parse", "--verify", ref + "^{commit}") == pin and
                not git(path, "status", "--porcelain", "--untracked-files=all", "--ignored"),
                f"{role}: checkout, tracked ref or contents disagree with manifest")
        paths[role] = str(path)
    # Historical gateways predate split publication. Read the contract from
    # the pinned Git object, even if a sparse checkout hides it on disk.
    contract = "ops/autonomy-source/paired-revisions.json"
    gateway = paths["gateway"]
    revision = roles["gateway"]["pin"]
    entry = git(gateway, "--no-replace-objects", "ls-tree", revision, "--", contract)
    if entry:
        require(entry.startswith("100644 blob "), "Invalid paired revisions file")
        pair = json.loads(git(gateway, "--no-replace-objects", "show", f"{revision}:{contract}"))
        exact_keys(pair, ("worker", "trusted-executor"))
        for role, key in (("worker", "worker"), ("executor", "trusted-executor")):
            require(roles[role]["pin"] == pair[key],
                    f"{role}: incompatible with gateway paired revisions")
    return paths


def sync_directory(path):
    fd = os.open(path, os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


@dataclass(frozen=True)
class File:
    body: bytes
    mode: int
    uid: int
    gid: int

    @classmethod
    def read(cls, path):
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, "rb") as stream:
            info = os.fstat(stream.fileno())
            require(stat.S_ISREG(info.st_mode), f"Expected regular file at {path}")
            return cls(stream.read(), stat.S_IMODE(info.st_mode), info.st_uid, info.st_gid)

    def install(self, path):
        with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as stream:
            staging = Path(stream.name)
            try:
                stream.write(self.body)
                stream.flush()
                info = os.fstat(stream.fileno())
                if (info.st_uid, info.st_gid) != (self.uid, self.gid):
                    os.fchown(stream.fileno(), self.uid, self.gid)
                os.fchmod(stream.fileno(), self.mode)
                os.fsync(stream.fileno())
                os.replace(staging, path)
                sync_directory(path.parent)
            finally:
                staging.unlink(missing_ok=True)


def install_link(path, target):
    with tempfile.TemporaryDirectory(dir=path.parent) as directory:
        staging = Path(directory) / "link"
        staging.symlink_to(target)
        os.replace(staging, path)
        sync_directory(path.parent)


def read_optional(path):
    try:
        return File.read(path)
    except FileNotFoundError:
        return None


def install_file(path, file):
    if file is None:
        path.unlink(missing_ok=True)
        sync_directory(path.parent)
    else:
        file.install(path)


def socket_metadata(value):
    exact_keys(value, ("path", "uid", "gid", "mode"))
    absolute(value["path"])
    require(all(type(value[key]) is int and value[key] >= 0
                for key in ("uid", "gid", "mode")), "Invalid broker socket metadata")


class Controller:
    def __init__(self, path):
        self.path = absolute(path)

    def __call__(self, operation, payload=None):
        # The adapter is trusted operator code. Never forward its stderr or payloads.
        result = subprocess.run([self.path, operation], input=json.dumps(payload),
                                capture_output=True, text=True, timeout=60, check=False)
        require(result.returncode == 0, f"Controller failed during {operation}")
        try:
            return json.loads(result.stdout)
        except ValueError:
            raise ValueError(f"Invalid controller response during {operation}") from None

    def confirm(self, operation, payload=None):
        require(self(operation, payload) is True, f"Controller did not confirm {operation}")

    def state(self):
        state = self("observe")
        exact_keys(state, ("admission_open", "units", "broker_socket"))
        require(type(state["admission_open"]) is bool, "Invalid admission state")
        exact_keys(state["units"], UNITS)
        for record in state["units"].values():
            exact_keys(record, ("active", "enabled"))
            require(all(type(value) is bool for value in record.values()), "Unstable unit state")
        listener = state["broker_socket"]
        if listener is not None:
            socket_metadata(listener)
        require(state["units"]["broker_socket"]["active"] == (listener is not None),
                "Broker listener and filesystem socket disagree")
        return state


class Cutover:
    def __init__(self, manifest, controller, journal):
        exact_keys(manifest, ("gateway_link", "previous", "candidate", "files", "broker_socket"))
        socket_metadata(manifest["broker_socket"])
        require(manifest["broker_socket"]["mode"] == 0o600, "Candidate broker socket must be private")
        self.link = absolute(manifest["gateway_link"])
        self.original_link = os.readlink(self.link)
        self.previous = verify_roles(manifest["previous"])
        self.candidate = verify_roles(manifest["candidate"])
        require(str(self.link.resolve(strict=True)) == self.previous["gateway"],
                "Gateway link does not resolve to the verified rollback release")
        self.controller = controller
        self.journal = journal
        self.manifest = manifest
        exact_keys(manifest["files"], FILES)
        self.paths, self.before, self.after = {}, {}, {}
        for name, spec in manifest["files"].items():
            exact_keys(spec, ("path", "previous_sha256", "candidate_path", "candidate_sha256"))
            path = absolute(spec["path"])
            require(path.parent.resolve(strict=True) == path.parent,
                    f"{name}: destination parent must be canonical")
            before = read_optional(path)
            after = File.read(absolute(spec["candidate_path"]))
            require((digest(before.body) if before else None) == spec["previous_sha256"] and
                    digest(after.body) == spec["candidate_sha256"],
                    f"{name}: previous or candidate checksum mismatch")
            self.paths[name] = path
            self.before[name] = before
            mode = before.mode if before else (0o644 if name in ("broker_service", "broker_socket") else 0o600)
            owner = (before.uid, before.gid) if before else (os.getuid(), os.getgid())
            self.after[name] = File(after.body, mode, *owner)
        require(len(set(self.paths.values()) | {self.link}) == len(FILES) + 1,
                "Destinations must be distinct")
        self.original = controller.state()
        self.probe(self.previous)

    def probe(self, paths):
        self.controller.confirm("probe", paths)

    def fence(self):
        self.controller.confirm("admission", False)
        require(not self.controller.state()["admission_open"], "Admission fence readback failed")

    def apply(self, target, files, link):
        for unit in STOP_ORDER:
            self.controller.confirm("active", {"unit": unit, "value": False})
        for name, path in self.paths.items():
            install_file(path, files[name])
        install_link(self.link, link)
        self.controller.confirm("reload")
        for unit in UNITS:
            self.controller.confirm("enabled", {"unit": unit, "value": target["units"][unit]["enabled"]})
        for unit in UNITS:
            if target["units"][unit]["active"]:
                self.controller.confirm("active", {"unit": unit, "value": True})

    def verify(self, state, files, link, roles):
        require(os.readlink(self.link) == link, "Gateway link readback failed")
        require(all(read_optional(self.paths[name]) == files[name] for name in FILES),
                "Configuration readback failed")
        require(self.controller.state() == dict(state, admission_open=False),
                "Unit, broker socket or admission readback failed")
        self.probe(roles)
        require(self.controller.state() == dict(state, admission_open=False),
                "State changed during runtime probes")

    def release(self):
        original = self.original["admission_open"]
        self.controller.confirm("admission", original)
        require(self.controller.state()["admission_open"] == original, "Admission release readback failed")

    def snapshot(self):
        self.journal.mkdir(mode=0o700)
        for name, file in self.before.items():
            if file is not None:
                File(file.body, 0o600, os.getuid(), os.getgid()).install(self.journal / name)
        record = {"manifest": self.manifest, "link": self.original_link, "state": self.original,
                  "metadata": {name: [file.mode, file.uid, file.gid] if file else None
                               for name, file in self.before.items()}}
        File(json.dumps(record).encode(), 0o600, os.getuid(), os.getgid()).install(self.journal / "snapshot.json")
        sync_directory(self.journal.parent)

    def finish(self):
        # Keep the protected snapshot for inspection. Only unresolved attempts block retries.
        os.replace(self.journal, self.journal.with_name(f"{self.journal.name}.{self.journal.stat().st_ino}"))
        sync_directory(self.journal.parent)

    def run(self):
        self.snapshot()
        changed = False
        # The release preserves enablement and the socket contract. The broker service
        # retains its prior activation state because the socket can activate it.
        target = dict(self.original, units={unit: dict(state) for unit, state in self.original["units"].items()})
        for unit in UNITS:
            if unit != "broker_service":
                target["units"][unit]["active"] = True
        target["units"]["broker_socket"]["enabled"] = True
        target["broker_socket"] = self.manifest["broker_socket"]
        try:
            self.fence()
            self.controller.confirm("drain")
            self.verify(self.original, self.before, self.original_link, self.previous)
            require(verify_roles(self.manifest["candidate"]) == self.candidate, "Candidate paths changed")
            changed = True
            self.apply(target, self.after, self.candidate["gateway"])
            self.verify(target, self.after, self.candidate["gateway"], self.candidate)
            self.release()
        except BaseException as failure:
            try:
                self.fence()
                if changed:
                    self.controller.confirm("drain")
                    require(verify_roles(self.manifest["previous"]) == self.previous, "Rollback sources changed")
                    self.apply(self.original, self.before, self.original_link)
                self.verify(self.original, self.before, self.original_link, self.previous)
                self.release()
            except BaseException as rollback:
                try:
                    self.fence()
                except BaseException:
                    raise RuntimeError(f"Rollback and admission fence uncertain. Inspect {self.journal}") from rollback
                raise RuntimeError(f"Rollback uncertain. Admission fenced. Inspect {self.journal}") from rollback
            self.finish()
            raise RuntimeError("Cutover failed. Original release and admission state verified.") from failure
        self.finish()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--controller", required=True)
    parser.add_argument("--state-dir", type=Path, required=True,
                        help="Existing private coordination directory shared by all entry points")
    args = parser.parse_args()
    state = absolute(args.state_dir).resolve(strict=True)
    info = state.stat()
    require(stat.S_ISDIR(info.st_mode) and info.st_uid == os.getuid() and
            stat.S_IMODE(info.st_mode) == 0o700, "Expected an operator-owned state directory with mode 0700")
    journal = state / "unresolved"
    with os.fdopen(os.open(state / "lock", os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600), "w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        require(not os.path.lexists(journal), f"An unresolved cutover requires recovery: {journal}")
        Cutover(json.loads(args.manifest.read_text()), Controller(args.controller), journal).run()
    print("Candidate release and admission state verified.")


def interrupted(signum, _frame):
    raise InterruptedError(f"Interrupted by signal {signum}")


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, interrupted)
    signal.signal(signal.SIGHUP, interrupted)
    main()
