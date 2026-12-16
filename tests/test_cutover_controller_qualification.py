"""Isolated qualification and fault-injection tests for the real cutover controller and transport."""
import hashlib
import http.server
import json
import os
from pathlib import Path
import socket
import ssl
import stat
import subprocess
import sys
import tempfile
import threading
import unittest


REPO_ROOT = Path(__file__).resolve().parents[1]
CUTOVER_DIR = REPO_ROOT / "ops/autonomy-source/cutover"
sys.path.insert(0, str(CUTOVER_DIR))

from transport import HostConfig, ScopedHostTransport, TransportError, probe_https_health  # noqa: E402


FILES = (
    "worker_env",
    "agent_dropin",
    "coordinator_dropin",
    "executor_dropin",
    "broker_service",
    "broker_socket",
    "broker_ca",
)
UNITS = ("gateway", "broker_socket", "broker_service", "executor", "coordinator", "agent")

# Realistic systemctl stub that records exact argv, enforces --user vs system,
# manages a real Unix socket inode for broker.socket, and supports fault injection.
SYSTEMCTL_STUB = r'''#!/usr/bin/env python3
import json
import os
from pathlib import Path
import socket
import sys

state_path = Path(os.environ["STUB_SYSTEMCTL_STATE"])
log_path = Path(os.environ["STUB_SYSTEMCTL_LOG"])
state = json.loads(state_path.read_text())

args = sys.argv[1:]
with log_path.open("a") as fh:
    fh.write(json.dumps(args) + "\n")

scope = "system"
if args and args[0] == "--user":
    scope = "user"
    args = args[1:]

# Enforce expected scope per stub instance if configured.
expected_scope = os.environ.get("STUB_EXPECTED_SCOPE")
if expected_scope and scope != expected_scope:
    sys.stderr.write(f"wrong scope {scope}\n")
    sys.exit(2)

# Check fault injection: faults is a list of [match_prefix, mode]
# mode: "before" (fail before mutation), "after" (mutate then exit 1 = ACK loss),
#       "wrong-mode" (mutate socket to 0660), "linger" (do not remove socket on stop)
cmd_key = " ".join(args)
fault = None
faults = state.get("faults", [])
if faults and cmd_key.startswith(faults[0][0]):
    fault = faults.pop(0)
    state_path.write_text(json.dumps(state))
    if fault[1] == "before":
        sys.exit(1)

if args == ["daemon-reload"]:
    state["reloads"] = state.get("reloads", 0) + 1
    state_path.write_text(json.dumps(state))
    if fault and fault[1] == "after":
        sys.exit(1)
    sys.exit(0)

if args and args[0] == "show":
    unit = args[-1]
    u = state["units"][unit]
    sys.stdout.write(f"{u['ActiveState']}\n{u['UnitFileState']}\n")
    sys.exit(0)

if len(args) == 2 and args[0] in ("start", "stop", "enable", "disable"):
    verb, unit = args
    u = state["units"][unit]
    sock_path = Path(state["broker_socket_path"])
    if verb == "start":
        u["ActiveState"] = "active"
        if unit == state["broker_socket_unit"] and not sock_path.exists():
            with socket.socket(socket.AF_UNIX) as s:
                s.bind(str(sock_path))
                sock_path.chmod(0o600)
        if fault and fault[1] == "wrong-mode" and unit == state["broker_socket_unit"]:
            sock_path.chmod(0o660)
    elif verb == "stop":
        u["ActiveState"] = "inactive"
        if unit == state["broker_socket_unit"]:
            if not (fault and fault[1] == "linger"):
                sock_path.unlink(missing_ok=True)
    elif verb == "enable":
        u["UnitFileState"] = "enabled"
    elif verb == "disable":
        u["UnitFileState"] = "disabled"
    state_path.write_text(json.dumps(state))
    if fault and fault[1] == "after":
        sys.exit(1)
    sys.exit(0)

sys.stderr.write(f"unsupported systemctl args: {args}\n")
sys.exit(2)
'''

HOST_ID_STUB = r'''#!/usr/bin/env python3
import os, sys
sys.stdout.write(os.environ["STUB_HOST_ID"] + "\n")
'''

DRAIN_PROBE_STUB = r'''#!/usr/bin/env python3
import json, os, sys
from pathlib import Path
p = Path(os.environ["STUB_DRAIN_STATE"])
data = json.loads(p.read_text())
sys.stdout.write(json.dumps({"idle": bool(data.get("idle", False))}) + "\n")
'''


def _generate_test_tls_certs(cert_dir: Path, cn: str = "gateway.cutover.test"):
    """Generate a self-signed test CA and server certificate with SAN=DNS:<cn>,IP:127.0.0.1."""
    ca_key = cert_dir / "ca.key"
    ca_crt = cert_dir / "ca.crt"
    srv_key = cert_dir / "server.key"
    srv_csr = cert_dir / "server.csr"
    srv_crt = cert_dir / "server.crt"
    ext_cfg = cert_dir / "ext.cnf"
    ext_cfg.write_text(
        f"subjectAltName=DNS:{cn},IP:127.0.0.1\n"
        "extendedKeyUsage=serverAuth\n"
    )
    subprocess.run(
        [
            "openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes",
            "-keyout", str(ca_key), "-out", str(ca_crt),
            "-days", "1", "-subj", "/CN=CutoverTestCA",
            "-addext", "basicConstraints=critical,CA:TRUE",
            "-addext", "keyUsage=critical,keyCertSign,cRLSign",
        ],
        check=True,
        capture_output=True,
    )
    subprocess.run(
        [
            "openssl", "req", "-newkey", "rsa:2048", "-nodes",
            "-keyout", str(srv_key), "-out", str(srv_csr),
            "-subj", f"/CN={cn}",
        ],
        check=True,
        capture_output=True,
    )
    subprocess.run(
        [
            "openssl", "x509", "-req", "-in", str(srv_csr),
            "-CA", str(ca_crt), "-CAkey", str(ca_key), "-CAcreateserial",
            "-out", str(srv_crt), "-days", "1", "-extfile", str(ext_cfg),
        ],
        check=True,
        capture_output=True,
    )
    return ca_crt, srv_crt, srv_key


class _HealthHandler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/health":
            body = json.dumps({"status": "ok", "service": "autonomy-mcp"}).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        else:
            self.send_response(404)
            self.end_headers()

    def log_message(self, _fmt, *_args):
        pass


class _QuietTLSHTTPServer(http.server.HTTPServer):
    def handle_error(self, request, client_address):
        exc = sys.exc_info()[1]
        if isinstance(exc, (BrokenPipeError, ConnectionResetError, ssl.SSLError)):
            return
        super().handle_error(request, client_address)


class _TLSHealthServer:
    def __init__(self, srv_crt: Path, srv_key: Path):
        self.httpd = _QuietTLSHTTPServer(("127.0.0.1", 0), _HealthHandler)
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.load_cert_chain(certfile=str(srv_crt), keyfile=str(srv_key))
        self.httpd.socket = ctx.wrap_socket(self.httpd.socket, server_side=True)
        self.port = self.httpd.server_address[1]
        self.thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)

    def start(self):
        self.thread.start()
        return self

    def stop(self):
        self.httpd.shutdown()
        self.httpd.server_close()


class TestRealCutoverControllerQualification(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp_root = tempfile.TemporaryDirectory()
        cls.addClassCleanup(cls.tmp_root.cleanup)
        cls.root = Path(cls.tmp_root.name)

        # Create verified previous and candidate git checkouts for all 4 roles.
        cls.releases = {}
        for gen in ("previous", "candidate"):
            cls.releases[gen] = {}
            for role in ("gateway", "worker", "executor", "vps_dependency"):
                path = cls.root / f"{role}-{gen}"
                path.mkdir()
                cls._git(path, "init", "-q")
                (path / "source.txt").write_text(f"{role}:{gen}\n")
                cls._git(path, "add", "source.txt")
                cls._git(
                    path,
                    "-c", "user.name=Qual",
                    "-c", "user.email=qual@example.invalid",
                    "commit", "-qm", f"{role} {gen}",
                )
                pin = cls._git(path, "rev-parse", "HEAD")
                ref = "refs/remotes/origin/verified"
                cls._git(path, "update-ref", ref, pin)
                cls.releases[gen][role] = {"path": str(path), "pin": pin, "ref": ref}

        # Generate test TLS CA and server cert + start local HTTPS health server.
        cls.cert_dir = cls.root / "certs"
        cls.cert_dir.mkdir()
        cls.ca_crt, cls.srv_crt, cls.srv_key = _generate_test_tls_certs(cls.cert_dir, cn="gateway.cutover.test")
        cls.tls_server = _TLSHealthServer(cls.srv_crt, cls.srv_key).start()
        cls.addClassCleanup(cls.tls_server.stop)

    @staticmethod
    def _git(path: Path, *args: str) -> str:
        return subprocess.check_output(["git", "-C", str(path), *args], text=True).strip()

    def _build_env(self, *, broker_initially_active=False, drain_idle=True, faults=None, vps_host_id="vps-host-01"):
        """Create an isolated synthetic host root, manifest, and controller config."""
        case_dir = Path(tempfile.mkdtemp(dir=self.root))
        host_root = case_dir / "host"
        staged_root = case_dir / "staged"
        state_dir = case_dir / "state"
        bin_dir = case_dir / "bin"
        for d in (host_root, staged_root, state_dir, bin_dir):
            d.mkdir()
        state_dir.chmod(0o700)

        gateway_link = host_root / "gateway-current"
        gateway_link.symlink_to(self.releases["previous"]["gateway"]["path"])

        files_spec = {}
        for name in FILES:
            dest = host_root / name
            cand = staged_root / name
            prev_body = f"previous-{name}\n".encode()
            cand_body = f"candidate-{name}\n".encode()
            dest.write_bytes(prev_body)
            dest.chmod(0o644 if name in ("broker_service", "broker_socket") else 0o600)
            cand.write_bytes(cand_body)
            files_spec[name] = {
                "path": str(dest),
                "previous_sha256": hashlib.sha256(prev_body).hexdigest(),
                "candidate_path": str(cand),
                "candidate_sha256": hashlib.sha256(cand_body).hexdigest(),
            }

        broker_sock = host_root / "turn-broker.sock"
        if broker_initially_active:
            with socket.socket(socket.AF_UNIX) as s:
                s.bind(str(broker_sock))
                broker_sock.chmod(0o600)

        manifest = {
            "gateway_link": str(gateway_link),
            "previous": self.releases["previous"],
            "candidate": self.releases["candidate"],
            "files": files_spec,
            "broker_socket": {
                "path": str(broker_sock),
                "uid": os.getuid(),
                "gid": os.getgid(),
                "mode": 0o600,
            },
        }
        manifest_path = case_dir / "manifest.json"
        manifest_bytes = json.dumps(manifest, indent=2).encode("utf-8")
        manifest_path.write_bytes(manifest_bytes)
        manifest_sha = hashlib.sha256(manifest_bytes).hexdigest()

        # Write stubs
        systemctl_stub = bin_dir / "systemctl"
        systemctl_stub.write_text(SYSTEMCTL_STUB)
        systemctl_stub.chmod(0o755)

        vps_id_stub = bin_dir / "vps-host-id"
        vps_id_stub.write_text(f"#!/bin/sh\nprintf '%s\\n' {vps_host_id!r}\n")
        vps_id_stub.chmod(0o755)

        yoga_id_stub = bin_dir / "yoga-host-id"
        yoga_id_stub.write_text("#!/bin/sh\nprintf 'yoga-host-01\\n'\n")
        yoga_id_stub.chmod(0o755)

        maintenance_stub = bin_dir / "maintenance"
        maintenance_stub.write_text(f"#!{sys.executable}\n" + """
import json
import os
from pathlib import Path
import sys
state_path = Path(os.environ["STUB_MAINTENANCE_STATE"])
state = json.loads(state_path.read_text())
operation = sys.argv[1]
idle = json.loads(Path(os.environ["STUB_DRAIN_STATE"]).read_text())["idle"]
if operation == "close" and state["admission_open"]:
    state.update(admission_open=False, generation=state["generation"]+1, drained=False)
elif operation == "drain":
    state["drained"] = idle and not state["admission_open"]
elif operation == "open":
    if not idle or not state["drained"] or int(sys.argv[2]) != state["generation"]:
        raise SystemExit(1)
    state.update(admission_open=True, drained=False)
state_path.write_text(json.dumps(state))
if operation in {"drain", "assert_sealed"}:
    state["idle"] = idle and state["drained"]
print(json.dumps(state))
""")
        maintenance_stub.chmod(0o755)

        drain_state_path = case_dir / "drain-state.json"
        drain_state_path.write_text(json.dumps({"idle": drain_idle}))

        systemctl_state_path = case_dir / "systemctl-state.json"
        systemctl_log_path = case_dir / "systemctl.log"
        systemctl_state = {
            "broker_socket_path": str(broker_sock),
            "broker_socket_unit": "autonomy-v1-turn-broker.socket",
            "faults": faults or [],
            "reloads": 0,
            "units": {
                "companions-gateway.service": {"ActiveState": "active", "UnitFileState": "enabled"},
                "autonomy-v1-turn-broker.socket": {
                    "ActiveState": "active" if broker_initially_active else "inactive",
                    "UnitFileState": "enabled" if broker_initially_active else "disabled",
                },
                "autonomy-v1-turn-broker.service": {"ActiveState": "inactive", "UnitFileState": "disabled"},
                "autonomy-v1-executor.service": {"ActiveState": "active", "UnitFileState": "enabled"},
                "autonomy-v1-coordinator.service": {"ActiveState": "active", "UnitFileState": "enabled"},
                "autonomy-v1-agent.service": {"ActiveState": "active", "UnitFileState": "enabled"},
            },
        }
        systemctl_state_path.write_text(json.dumps(systemctl_state))

        fence_file = case_dir / "admission-fence.json"
        fence_file.write_text(json.dumps({"admission_open": True, "generation": 0, "drained": False}))
        fence_file.chmod(0o600)

        controller_config = {
            "manifest_path": str(manifest_path),
            "manifest_sha256": manifest_sha,
            "hosts": {
                "vps": {
                    "expected_host_id": "vps-host-01",
                    "transport": "local",
                    "systemctl_scope": "system",
                    "systemctl_bin": str(systemctl_stub),
                    "host_id_bin": str(vps_id_stub),
                },
                "yoga": {
                    "expected_host_id": "yoga-host-01",
                    "transport": "local",
                    "systemctl_scope": "user",
                    "systemctl_bin": str(systemctl_stub),
                    "host_id_bin": str(yoga_id_stub),
                },
            },
            "units": {
                "gateway": {"host": "vps", "unit": "companions-gateway.service"},
                "broker_socket": {"host": "yoga", "unit": "autonomy-v1-turn-broker.socket"},
                "broker_service": {"host": "yoga", "unit": "autonomy-v1-turn-broker.service"},
                "executor": {"host": "yoga", "unit": "autonomy-v1-executor.service"},
                "coordinator": {"host": "yoga", "unit": "autonomy-v1-coordinator.service"},
                "agent": {"host": "yoga", "unit": "autonomy-v1-agent.service"},
            },
            "broker_socket_host": "yoga",
            "broker_socket_path": str(broker_sock),
            "maintenance_command": [str(maintenance_stub)],
            "gateway_health_probe": {
                "url": f"https://127.0.0.1:{self.tls_server.port}/health",
                "ca_file": str(self.ca_crt),
                "expected_peer_hostname": "gateway.cutover.test",
                "expected_service": "autonomy-mcp",
            },
            "broker_tls_probe": {
                "host": "127.0.0.1",
                "port": self.tls_server.port,
                "ca_file": str(self.ca_crt),
                "expected_peer_hostname": "gateway.cutover.test",
            },
        }
        config_path = case_dir / "controller-config.json"
        config_path.write_text(json.dumps(controller_config, indent=2))

        env = os.environ.copy()
        env["AUTONOMY_CUTOVER_CONTROLLER_CONFIG"] = str(config_path)
        env["STUB_SYSTEMCTL_STATE"] = str(systemctl_state_path)
        env["STUB_SYSTEMCTL_LOG"] = str(systemctl_log_path)
        env["STUB_MAINTENANCE_STATE"] = str(fence_file)
        env["STUB_DRAIN_STATE"] = str(drain_state_path)

        return {
            "case_dir": case_dir,
            "manifest_path": manifest_path,
            "config_path": config_path,
            "state_dir": state_dir,
            "gateway_link": gateway_link,
            "broker_sock": broker_sock,
            "fence_file": fence_file,
            "systemctl_state_path": systemctl_state_path,
            "systemctl_log_path": systemctl_log_path,
            "drain_state_path": drain_state_path,
            "env": env,
        }

    def _run_cutover(self, ctx, entrypoint="vps-gateway.py"):
        cmd = [
            str(CUTOVER_DIR / entrypoint),
            "--manifest", str(ctx["manifest_path"]),
            "--controller", str(CUTOVER_DIR / "controller.py"),
            "--state-dir", str(ctx["state_dir"]),
        ]
        if entrypoint.endswith(".py"):
            cmd = [sys.executable, *cmd]
        elif entrypoint.endswith(".sh"):
            cmd = ["bash", *cmd]
        return subprocess.run(cmd, env=ctx["env"], capture_output=True, text=True, timeout=180, check=False)

    def test_end_to_end_real_controller_and_command_sequencing(self):
        """Full coordinated cutover through vps-gateway.py with real controller, TLS probe, and socket."""
        ctx = self._build_env(broker_initially_active=False, drain_idle=True)
        res = self._run_cutover(ctx, "vps-gateway.py")
        self.assertEqual(res.returncode, 0, msg=res.stderr)
        self.assertIn("Candidate release and admission state verified.", res.stdout)

        # Verify gateway symlink now points to candidate.
        self.assertEqual(
            str(ctx["gateway_link"].resolve(strict=True)),
            self.releases["candidate"]["gateway"]["path"],
        )
        # Verify real Unix socket exists with mode 0600.
        info = os.lstat(ctx["broker_sock"])
        self.assertTrue(stat.S_ISSOCK(info.st_mode))
        self.assertEqual(stat.S_IMODE(info.st_mode), 0o600)
        # Verify admission restored to open.
        self.assertTrue(json.loads(ctx["fence_file"].read_text())["admission_open"])

        # Verify exact systemctl command construction: no --now on enable, daemon-reload on both hosts.
        logged = [json.loads(line) for line in ctx["systemctl_log_path"].read_text().splitlines()]
        self.assertTrue(any(cmd == ["daemon-reload"] for cmd in logged))
        self.assertTrue(any(cmd == ["--user", "daemon-reload"] for cmd in logged))
        for cmd in logged:
            self.assertNotIn("--now", cmd)

    def test_scoped_ssh_transport_argv_and_host_identity_fail_closed(self):
        """Scoped SSH transport builds strict non-shell argv and rejects wrong host identity."""
        cfg = HostConfig.from_dict(
            "vps",
            {
                "expected_host_id": "vps-prod-01",
                "transport": "ssh",
                "systemctl_scope": "system",
                "ssh_target": "deploy@vps.example.invalid",
                "ssh_port": 2222,
                "ssh_known_hosts": "/etc/cutover/known_hosts",
                "ssh_identity_file": "/etc/cutover/id_ed25519",
            },
        )
        transport = ScopedHostTransport(cfg)
        argv = transport.build_argv(["/usr/bin/systemctl", "daemon-reload"])
        self.assertIn("BatchMode=yes", argv)
        self.assertIn("StrictHostKeyChecking=yes", argv)
        self.assertIn("UserKnownHostsFile=/etc/cutover/known_hosts", argv)
        self.assertIn("IdentitiesOnly=yes", argv)
        self.assertIn("ForwardAgent=no", argv)
        self.assertIn("ForwardX11=no", argv)
        self.assertIn("PermitLocalCommand=no", argv)
        self.assertIn("-T", argv)
        self.assertIn("-n", argv)
        self.assertEqual(argv[-3:], ["deploy@vps.example.invalid", "/usr/bin/systemctl", "daemon-reload"])

        # Reject control characters in argv.
        with self.assertRaises(TransportError):
            transport.build_argv(["/usr/bin/systemctl", "start\nrm -rf /"])

        # Wrong host identity fails closed before any mutation.
        ctx = self._build_env(vps_host_id="wrong-host-99")
        res = self._run_cutover(ctx)
        self.assertNotEqual(res.returncode, 0)
        self.assertEqual(
            str(ctx["gateway_link"].resolve(strict=True)),
            self.releases["previous"]["gateway"]["path"],
        )

    def test_tls_peer_identity_mismatch_fails_closed(self):
        """HTTPS health probe fails closed when peer certificate hostname disagrees."""
        with self.assertRaises(TransportError):
            probe_https_health(
                url=f"https://127.0.0.1:{self.tls_server.port}/health",
                ca_file=str(self.ca_crt),
                expected_peer_hostname="wrong-peer.cutover.test",
                expected_service="autonomy-mcp",
            )

        # Also verify full cutover fails closed when controller config has wrong peer hostname.
        ctx = self._build_env()
        cfg = json.loads(ctx["config_path"].read_text())
        cfg["gateway_health_probe"]["expected_peer_hostname"] = "wrong-peer.cutover.test"
        ctx["config_path"].write_text(json.dumps(cfg))
        res = self._run_cutover(ctx)
        self.assertNotEqual(res.returncode, 0)
        self.assertEqual(
            str(ctx["gateway_link"].resolve(strict=True)),
            self.releases["previous"]["gateway"]["path"],
        )

    def test_stale_manifest_fails_closed(self):
        """Modified/stale manifest fails closed before any service or file mutation."""
        ctx = self._build_env()
        # Mutate manifest file without updating controller's pinned manifest_sha256.
        ctx["manifest_path"].write_text(ctx["manifest_path"].read_text() + "\n")
        res = self._run_cutover(ctx)
        self.assertNotEqual(res.returncode, 0)
        self.assertEqual(
            str(ctx["gateway_link"].resolve(strict=True)),
            self.releases["previous"]["gateway"]["path"],
        )

    def test_unstable_systemd_state_and_unsupported_enablement_fail_closed(self):
        """Unstable ActiveState (activating) or unsupported UnitFileState (static/masked) fail closed."""
        for field, bad_value in (("ActiveState", "activating"), ("UnitFileState", "static")):
            with self.subTest(field=field, bad_value=bad_value):
                ctx = self._build_env()
                st = json.loads(ctx["systemctl_state_path"].read_text())
                st["units"]["autonomy-v1-agent.service"][field] = bad_value
                ctx["systemctl_state_path"].write_text(json.dumps(st))
                res = self._run_cutover(ctx)
                self.assertNotEqual(res.returncode, 0)
                self.assertEqual(
                    str(ctx["gateway_link"].resolve(strict=True)),
                    self.releases["previous"]["gateway"]["path"],
                )

    def test_drain_busy_blocks_mutation_and_leaves_admission_fenced(self):
        """Busy evidence prevents both service mutation and reopening."""
        ctx = self._build_env(drain_idle=False)
        res = self._run_cutover(ctx, "yoga-workers.sh")
        self.assertNotEqual(res.returncode, 0)
        self.assertIn("Rollback uncertain. Admission fenced.", res.stderr)
        self.assertEqual(
            str(ctx["gateway_link"].resolve(strict=True)),
            self.releases["previous"]["gateway"]["path"],
        )
        self.assertFalse(json.loads(ctx["fence_file"].read_text())["admission_open"])
        self.assertTrue((ctx["state_dir"] / "unresolved").exists())
        self.assertFalse(ctx["systemctl_log_path"].exists())

    def test_fault_injection_before_after_ack_loss_and_wrong_socket_mode(self):
        """Failure before/after consequential steps, ACK loss, and wrong socket mode all roll back cleanly."""
        fault_cases = [
            ("fail-before-reload", [["daemon-reload", "before"]]),
            ("ack-loss-after-reload", [["daemon-reload", "after"]]),
            ("ack-loss-after-start-gateway", [["start companions-gateway.service", "after"]]),
            ("wrong-broker-socket-mode", [["start autonomy-v1-turn-broker.socket", "wrong-mode"]]),
        ]
        for label, faults in fault_cases:
            with self.subTest(label=label):
                ctx = self._build_env(broker_initially_active=True, faults=faults)
                res = self._run_cutover(ctx, "yoga-executor.sh")
                self.assertNotEqual(res.returncode, 0)
                self.assertIn("Original release and admission state verified.", res.stderr)
                self.assertEqual(
                    str(ctx["gateway_link"].resolve(strict=True)),
                    self.releases["previous"]["gateway"]["path"],
                )
                self.assertTrue(json.loads(ctx["fence_file"].read_text())["admission_open"])
                self.assertFalse((ctx["state_dir"] / "unresolved").exists())

    def test_rollback_uncertainty_keeps_admission_fenced_and_blocks_retry(self):
        """If rollback itself fails (e.g. reload fails during rollback), admission stays fenced and retry is blocked."""
        # First daemon-reload fails during candidate apply (VPS), then second daemon-reload fails during rollback.
        faults = [
            ["start autonomy-v1-executor.service", "before"],
            ["daemon-reload", "before"],
        ]
        ctx = self._build_env(broker_initially_active=False, faults=faults)
        res = self._run_cutover(ctx)
        self.assertNotEqual(res.returncode, 0)
        self.assertIn("Rollback uncertain. Admission fenced.", res.stderr)
        # Durable admission fence MUST remain closed.
        self.assertFalse(json.loads(ctx["fence_file"].read_text())["admission_open"])
        # Protected unresolved snapshot must exist.
        unresolved = ctx["state_dir"] / "unresolved"
        self.assertTrue((unresolved / "snapshot.json").is_file())
        # Retry must be blocked while unresolved exists.
        retry = self._run_cutover(ctx)
        self.assertNotEqual(retry.returncode, 0)
        self.assertIn("An unresolved cutover requires recovery", retry.stderr)


if __name__ == "__main__":
    unittest.main()
