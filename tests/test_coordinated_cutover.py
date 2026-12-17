"""Offline cutover through the operator entry points and synthetic host control."""
import fcntl
import hashlib
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import unittest


CUTOVER = Path(__file__).resolve().parents[1] / "ops/autonomy-source/cutover"
UNITS = ("gateway", "broker_socket", "broker_service", "executor", "coordinator", "agent")
FILES = ("worker_env", "agent_dropin", "coordinator_dropin", "executor_dropin",
         "broker_service", "broker_socket", "broker_ca")
CONTROLLER = r'''
import json
import os
from pathlib import Path
import socket
import stat
import sys

base = Path(__file__).parent
manifest = json.loads((base / "manifest.json").read_text())
state_file = base / "controller.json"
state = json.loads(state_file.read_text())
operation = sys.argv[1]
payload = json.load(sys.stdin)
key = operation
if operation in ("active", "enabled"):
    key += ":" + payload["unit"] + ":" + str(payload["value"])
if operation == "probe":
    key += ":" + ("candidate" if payload["gateway"].endswith("-candidate") else "previous")
if operation == "admission":
    key += ":" + str(payload)
sock = Path(manifest["broker_socket"]["path"])
with (base / "trace").open("a") as out:
    print(key, file=out)

fault = None
if state["faults"] and state["faults"][0][0] == key:
    fault = state["faults"].pop(0)
    state_file.write_text(json.dumps(state))
    if fault[1] == "before":
        sys.exit(1)
result = True
if operation == "observe":
    metadata = None
    if sock.exists():
        info = sock.stat()
        assert stat.S_ISSOCK(info.st_mode)
        metadata = dict(path=str(sock), mode=stat.S_IMODE(info.st_mode), uid=info.st_uid, gid=info.st_gid)
    result = dict(admission_open=state["admission_open"], units=state["units"], broker_socket=metadata)
elif operation == "admission":
    state["admission_open"] = payload
elif operation == "drain":
    result = not state["admission_open"] and not state["busy"]
elif operation in ("active", "enabled"):
    assert not state["admission_open"]
    unit, value = payload["unit"], payload["value"]
    if operation == "active" and value and unit in ("executor", "agent", "coordinator"):
        assert state["units"]["gateway"]["active"]
        assert state["units"]["broker_socket"]["active"] or not Path(manifest["files"]["broker_socket"]["path"]).exists()
        if unit in ("agent", "coordinator"):
            assert state["units"]["executor"]["active"]
    if operation == "active" and unit == "broker_socket":
        if value and not sock.exists():
            with socket.socket(socket.AF_UNIX) as listener:
                listener.bind(str(sock))
                sock.chmod(0o600)
        elif not value:
            sock.unlink(missing_ok=True)
    state["units"][unit][operation] = value
elif operation == "probe":
    record = manifest["candidate" if key.endswith("candidate") else "previous"]
    assert payload == {name: data["path"] for name, data in record.items()}
    assert Path(manifest["gateway_link"]).resolve() == Path(payload["gateway"])
elif operation == "reload":
    assert not state["admission_open"]
else:
    sys.exit(2)
state_file.write_text(json.dumps(state))
if fault and fault[1] == "wrong-mode":
    sock.chmod(0o660)
elif fault:
    sys.exit(1)
print(json.dumps(result))
'''


class TestCutover(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temporary = tempfile.TemporaryDirectory()
        cls.addClassCleanup(cls.temporary.cleanup)
        cls.root = Path(cls.temporary.name)
        cls.releases = {}
        for generation in ("previous", "candidate"):
            cls.releases[generation] = {}
            for role in ("gateway", "worker", "executor", "vps_dependency"):
                path = cls.root / f"{role}-{generation}"
                path.mkdir()
                cls.git(path, "init", "-q")
                (path / "source").write_text(f"{role} {generation}")
                cls.git(path, "add", "source")
                cls.git(path, "-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid",
                        "commit", "-qm", "Synthetic source")
                pin = cls.git(path, "rev-parse", "HEAD")
                ref = "refs/remotes/origin/verified"
                cls.git(path, "update-ref", ref, pin)
                cls.releases[generation][role] = dict(path=str(path), pin=pin, ref=ref)

        candidate = cls.releases["candidate"]
        gateway = candidate["gateway"]
        root = Path(gateway["path"])
        contract = root / "ops/autonomy-source/paired-revisions.json"
        contract.parent.mkdir(parents=True)
        contract.write_text(json.dumps({"worker": candidate["worker"]["pin"],
                                        "trusted-executor": candidate["executor"]["pin"]}))
        cls.git(root, "add", str(contract))
        cls.git(root, "-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid",
                "commit", "-qm", "Pin compatible worker and executor")
        gateway["pin"] = cls.git(root, "rev-parse", "HEAD")
        cls.git(root, "update-ref", gateway["ref"], gateway["pin"])

    @staticmethod
    def git(path, *args):
        return subprocess.check_output(["git", "-C", str(path), *args], text=True).strip()

    def setUp(self):
        temporary = tempfile.TemporaryDirectory(dir=self.root)
        self.addCleanup(temporary.cleanup)
        self.base = Path(temporary.name)
        self.state = self.base / "state"
        self.state.mkdir(mode=0o700)
        self.link = self.base / "current"
        self.relative_target = os.path.relpath(self.root / "gateway-previous", self.base)
        self.link.symlink_to(self.relative_target)
        self.control = self.base / "ctl"
        self.control.write_text(f"#!{sys.executable}\n" + CONTROLLER)
        self.control.chmod(0o700)
        self.manifest_path = self.base / "manifest.json"
        self.controller_path = self.base / "controller.json"
        self.expected_units = {unit: dict(active=not unit.startswith("broker_"), enabled=unit == "gateway")
                               for unit in UNITS}
        self.manifest = dict(self.releases, gateway_link=str(self.link), files={},
                             broker_socket=dict(path=str(self.base / "broker.sock"),
                                                uid=os.getuid(), gid=os.getgid(), mode=0o600))
        for name in FILES:
            live = self.base / name
            candidate = self.base / (name + ".candidate")
            old = ("previous " + name).encode()
            new = ("candidate " + name).encode()
            if not name.startswith("broker_"):
                live.write_bytes(old)
                live.chmod(0o640)
            candidate.write_bytes(new)
            self.manifest["files"][name] = dict(
                path=str(live), previous_sha256=hashlib.sha256(old).hexdigest() if live.exists() else None,
                candidate_path=str(candidate), candidate_sha256=hashlib.sha256(new).hexdigest())
        self.configure()

    def configure(self, faults=(), busy=False, admission_open=True):
        self.manifest_path.write_text(json.dumps(self.manifest))
        self.controller_path.write_text(json.dumps(dict(units=self.expected_units,
            faults=list(faults), busy=busy, admission_open=admission_open)))

    def invoke(self, entry="vps-gateway.py"):
        prefix = ["bash"] if entry.endswith(".sh") else [sys.executable]
        return subprocess.run([*prefix, str(CUTOVER / entry), "--manifest", str(self.manifest_path),
                               "--controller", str(self.control), "--state-dir", str(self.state)],
                              capture_output=True, text=True, timeout=120)

    def verify_previous(self, admission_open=True):
        self.assertEqual(os.readlink(self.link), self.relative_target)
        self.assertFalse((self.base / "broker.sock").exists())
        current = json.loads(self.controller_path.read_text())
        self.assertEqual(current["units"], self.expected_units)
        self.assertIs(current["admission_open"], admission_open)
        for name in FILES:
            path = self.base / name
            if name.startswith("broker_"):
                self.assertFalse(path.exists(), name)
            else:
                self.assertEqual(path.read_text(), "previous " + name)
                self.assertEqual(path.stat().st_mode & 0o777, 0o640)

    def verify_candidate(self, admission_open=True):
        self.assertEqual(self.link.resolve(), self.root / "gateway-candidate")
        self.assertTrue((self.base / "broker.sock").is_socket())
        for name in FILES:
            self.assertEqual((self.base / name).read_text(), "candidate " + name)
        current = json.loads(self.controller_path.read_text())
        self.assertIs(current["admission_open"], admission_open)
        self.assertEqual(current["units"]["broker_socket"], dict(active=True, enabled=True))
        self.assertFalse((self.state / "unresolved").exists())

    def test_gateway_entry_point_commit(self):
        run = self.invoke()
        self.assertEqual(run.returncode, 0, run.stderr)
        self.verify_candidate()

    def test_preexisting_closed_gate_stays_closed(self):
        self.configure(admission_open=False)
        run = self.invoke("yoga-workers.sh")
        self.assertEqual(run.returncode, 0, run.stderr)
        self.verify_candidate(admission_open=False)

    def test_fault_matrix(self):
        cases = (("admission:False", "before"), ("admission:False", "after"),
                 ("drain", "before"), ("active:agent:False", "after"),
                 ("reload", "before"), ("enabled:broker_socket:True", "after"),
                 ("active:broker_socket:True", "before"), ("active:broker_socket:True", "after"),
                 ("active:broker_socket:True", "wrong-mode"),
                 ("active:executor:True", "after"), ("active:coordinator:True", "after"),
                 ("probe:candidate", "before"), ("admission:True", "after"))
        for fault in cases:
            with self.subTest(fault=fault):
                self.setUp()
                self.configure([fault])
                run = self.invoke("yoga-executor.sh")
                self.assertNotEqual(run.returncode, 0)
                self.assertIn("Original release and admission state verified", run.stderr)
                self.verify_previous()
                self.assertFalse((self.state / "unresolved").exists())

    def test_uncertain_restore_fences_and_blocks_retry(self):
        self.configure([("probe:candidate", "before"), ("reload", "after")])
        run = self.invoke()
        self.assertNotEqual(run.returncode, 0)
        self.assertIn("Rollback uncertain. Admission fenced", run.stderr)
        self.assertFalse(json.loads(self.controller_path.read_text())["admission_open"])
        self.assertTrue((self.state / "unresolved" / "snapshot.json").is_file())
        trace = (self.base / "trace").read_text()
        self.assertIn("unresolved cutover requires recovery", self.invoke().stderr)
        self.assertEqual((self.base / "trace").read_text(), trace)

    def test_prior_active_broker_restored(self):
        for name in ("broker_service", "broker_socket", "broker_ca"):
            body = ("previous " + name).encode()
            (self.base / name).write_bytes(body)
            self.manifest["files"][name]["previous_sha256"] = hashlib.sha256(body).hexdigest()
        self.expected_units["broker_socket"] = dict(active=True, enabled=False)
        self.expected_units["broker_service"] = dict(active=True, enabled=True)
        self.configure([("probe:candidate", "before")])
        socket_path = self.base / "broker.sock"
        with socket.socket(socket.AF_UNIX) as fixture:
            fixture.bind(str(socket_path))
            socket_path.chmod(0o600)
        run = self.invoke()
        self.assertIn("Original release and admission state verified", run.stderr)
        self.assertTrue(socket_path.is_socket())
        self.assertEqual(socket_path.stat().st_mode & 0o777, 0o600)
        self.assertEqual(json.loads(self.controller_path.read_text())["units"], self.expected_units)
        for name in FILES:
            self.assertEqual((self.base / name).read_text(), "previous " + name)

    def test_drain_blocks_mutation(self):
        self.configure(busy=True)
        run = self.invoke()
        self.assertNotEqual(run.returncode, 0)
        self.verify_previous()
        self.assertNotIn("active:", (self.base / "trace").read_text())

    def test_incompatible_clean_roles_fail_before_controller(self):
        for role in ("worker", "executor"):
            with self.subTest(role=role):
                self.manifest["candidate"] = {
                    **self.releases["candidate"], role: self.releases["previous"][role],
                }
                self.configure()
                result = self.invoke()
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(f"{role}: incompatible with gateway paired revisions", result.stderr)
                self.assertFalse((self.base / "trace").exists())
                self.verify_previous()

    def test_bad_pins_and_hashes_fail_before_controller(self):
        self.manifest["candidate"] = {
            **self.manifest["candidate"],
            "vps_dependency": dict(self.manifest["candidate"]["vps_dependency"], pin="0" * 40),
        }
        self.configure()
        self.assertIn("vps_dependency: checkout", self.invoke().stderr)
        self.assertFalse((self.base / "trace").exists())
        self.manifest["candidate"] = self.releases["candidate"]
        self.manifest["files"]["worker_env"]["previous_sha256"] = "0" * 64
        self.configure()
        self.assertIn("worker_env: previous or candidate checksum mismatch", self.invoke().stderr)
        self.assertFalse((self.base / "trace").exists())
        self.verify_previous()

    def test_exclusive_lock_across_entry_points(self):
        with (self.state / "lock").open("w") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            self.assertNotEqual(self.invoke("yoga-executor.sh").returncode, 0)
        self.assertFalse((self.base / "trace").exists())
        self.verify_previous()


if __name__ == "__main__":
    unittest.main()
