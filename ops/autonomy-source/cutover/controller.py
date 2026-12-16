#!/usr/bin/env python3
"""Real coordinated cutover controller implementing the coordinated.py adapter protocol.

Configuration is supplied via AUTONOMY_CUTOVER_CONTROLLER_CONFIG (or --config PATH).
All host operations are routed through ScopedHostTransport (allowlisted argv only).
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import stat
import subprocess
import sys
import tempfile

# Allow running both as a standalone script and as an imported module.
sys.path.insert(0, str(Path(__file__).resolve().parent))
from transport import (  # noqa: E402
    HostConfig,
    ScopedHostTransport,
    TransportError,
    absolute_path,
    exact_keys,
    probe_https_health,
    require,
    validate_unit_name,
    verify_tls_peer_identity,
)


ROLES = ("gateway", "worker", "executor", "vps_dependency")
UNITS = ("gateway", "broker_socket", "broker_service", "executor", "coordinator", "agent")
HOSTS = ("vps", "yoga")


class ControllerError(RuntimeError):
    """Raised when a controller invariant or operation fails closed."""


def _sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _sync_dir(path: Path) -> None:
    fd = os.open(path, os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _atomic_write_json(path: Path, payload: dict) -> None:
    parent = path.parent
    require(parent.is_dir(), f"Parent directory does not exist: {parent}")
    body = (json.dumps(payload, sort_keys=True) + "\n").encode("utf-8")
    with tempfile.NamedTemporaryFile(dir=parent, delete=False) as stream:
        staging = Path(stream.name)
        try:
            stream.write(body)
            stream.flush()
            os.fchmod(stream.fileno(), 0o600)
            os.fsync(stream.fileno())
            os.replace(staging, path)
            _sync_dir(parent)
        finally:
            staging.unlink(missing_ok=True)


class RealCutoverController:
    """Fail-closed controller for coordinated gateway, worker, executor, and broker cutover."""

    def __init__(self, config: dict):
        exact_keys(
            config,
            (
                "manifest_path",
                "manifest_sha256",
                "hosts",
                "units",
                "broker_socket_host",
                "broker_socket_path",
                "admission_fence_file",
                "drain_probes",
                "gateway_health_probe",
                "broker_tls_probe",
            ),
        )
        self.manifest_path = absolute_path(config["manifest_path"])
        self.manifest_sha256 = config["manifest_sha256"]
        require(
            isinstance(self.manifest_sha256, str) and len(self.manifest_sha256) == 64,
            "manifest_sha256 must be a 64-char hex digest",
        )
        self.manifest = self._load_verified_manifest()

        exact_keys(config["hosts"], HOSTS)
        self.transports = {
            host: ScopedHostTransport(HostConfig.from_dict(host, config["hosts"][host]))
            for host in HOSTS
        }

        exact_keys(config["units"], UNITS)
        self.unit_map = {}
        for logical_unit, spec in config["units"].items():
            exact_keys(spec, ("host", "unit"))
            host = spec["host"]
            require(host in HOSTS, f"Unit {logical_unit}: unknown host {host!r}")
            self.unit_map[logical_unit] = (host, validate_unit_name(spec["unit"]))

        self.broker_socket_host = config["broker_socket_host"]
        require(self.broker_socket_host in HOSTS, "Invalid broker_socket_host")
        self.broker_socket_path = str(absolute_path(config["broker_socket_path"]))
        require(
            self.broker_socket_path == self.manifest["broker_socket"]["path"],
            "Controller broker_socket_path disagrees with manifest",
        )

        self.admission_fence_file = absolute_path(config["admission_fence_file"])
        require(
            self.admission_fence_file.parent.resolve(strict=True) == self.admission_fence_file.parent,
            "admission_fence_file parent must be canonical",
        )

        # Drain probes: list of allowlisted argv lists; each must exit 0 and print {"idle": true}.
        drain_probes = config["drain_probes"]
        require(isinstance(drain_probes, list), "drain_probes must be a list")
        self.drain_probes = []
        for idx, probe in enumerate(drain_probes):
            require(
                isinstance(probe, list) and len(probe) >= 1 and all(isinstance(a, str) and a for a in probe),
                f"drain_probes[{idx}]: must be a non-empty argv list",
            )
            absolute_path(probe[0])
            self.drain_probes.append(probe)

        self.gateway_health_probe = config["gateway_health_probe"]
        if self.gateway_health_probe is not None:
            exact_keys(
                self.gateway_health_probe,
                ("url", "ca_file", "expected_peer_hostname", "expected_service"),
            )

        self.broker_tls_probe = config["broker_tls_probe"]
        if self.broker_tls_probe is not None:
            exact_keys(
                self.broker_tls_probe,
                ("host", "port", "ca_file", "expected_peer_hostname"),
            )

    def _load_verified_manifest(self) -> dict:
        require(self.manifest_path.is_file(), f"Manifest file not found: {self.manifest_path}")
        actual = _sha256_file(self.manifest_path)
        require(
            actual == self.manifest_sha256,
            f"Stale or tampered manifest: expected {self.manifest_sha256}, got {actual}",
        )
        return json.loads(self.manifest_path.read_text(encoding="utf-8"))

    def _read_admission_open(self) -> bool:
        """Read durable admission state from admission_fence_file.

        File format: {"admission_open": bool}. Fails closed if missing or corrupt.
        """
        require(
            self.admission_fence_file.is_file(),
            f"Admission fence state file missing: {self.admission_fence_file}",
        )
        info = os.lstat(self.admission_fence_file)
        require(stat.S_ISREG(info.st_mode), "Admission fence file must be a regular file")
        try:
            data = json.loads(self.admission_fence_file.read_text(encoding="utf-8"))
        except ValueError:
            raise TransportError("Corrupt admission fence state file") from None
        exact_keys(data, ("admission_open",))
        require(type(data["admission_open"]) is bool, "Invalid admission_open value")
        return data["admission_open"]

    def _write_admission_open(self, open_state: bool) -> None:
        require(type(open_state) is bool, "admission payload must be a boolean")
        _atomic_write_json(self.admission_fence_file, {"admission_open": open_state})
        observed = self._read_admission_open()
        require(observed is open_state, "Admission fence readback failed")

    def observe(self) -> dict:
        # Re-verify manifest integrity on every observation so stale manifests fail closed.
        self._load_verified_manifest()
        admission_open = self._read_admission_open()
        units = {}
        for logical_unit in UNITS:
            host, unit_name = self.unit_map[logical_unit]
            units[logical_unit] = self.transports[host].observe_unit(unit_name)
        broker_socket = self.transports[self.broker_socket_host].observe_socket(self.broker_socket_path)
        require(
            units["broker_socket"]["active"] == (broker_socket is not None),
            "Broker listener unit state and filesystem socket disagree",
        )
        return {
            "admission_open": admission_open,
            "units": units,
            "broker_socket": broker_socket,
        }

    def admission(self, payload) -> bool:
        self._load_verified_manifest()
        require(type(payload) is bool, "admission requires a boolean payload")
        # Verify host identities before mutating admission state.
        for host in HOSTS:
            self.transports[host].verify_identity()
        self._write_admission_open(payload)
        return True

    def drain(self) -> bool:
        self._load_verified_manifest()
        if self._read_admission_open():
            return False
        for host in HOSTS:
            self.transports[host].verify_identity()
        for probe_argv in self.drain_probes:
            try:
                result = subprocess.run(
                    probe_argv,
                    capture_output=True,
                    text=True,
                    timeout=30,
                    check=False,
                )
            except (subprocess.TimeoutExpired, OSError):
                return False
            if result.returncode != 0:
                return False
            try:
                body = json.loads(result.stdout)
            except ValueError:
                return False
            if not isinstance(body, dict) or body.get("idle") is not True:
                return False
        return True

    def set_active(self, payload) -> bool:
        self._load_verified_manifest()
        require(not self._read_admission_open(), "Refusing service mutation while admission is open")
        exact_keys(payload, ("unit", "value"))
        logical_unit = payload["unit"]
        value = payload["value"]
        require(logical_unit in UNITS, f"Unknown logical unit {logical_unit!r}")
        require(type(value) is bool, "active value must be a boolean")
        host, unit_name = self.unit_map[logical_unit]
        transport = self.transports[host]
        transport.set_unit_active(unit_name, value)
        if logical_unit == "broker_socket" and not value:
            transport.wait_socket_absent(self.broker_socket_path)
        return True

    def set_enabled(self, payload) -> bool:
        self._load_verified_manifest()
        require(not self._read_admission_open(), "Refusing enablement mutation while admission is open")
        exact_keys(payload, ("unit", "value"))
        logical_unit = payload["unit"]
        value = payload["value"]
        require(logical_unit in UNITS, f"Unknown logical unit {logical_unit!r}")
        require(type(value) is bool, "enabled value must be a boolean")
        host, unit_name = self.unit_map[logical_unit]
        self.transports[host].set_unit_enabled(unit_name, value)
        return True

    def reload(self) -> bool:
        self._load_verified_manifest()
        require(not self._read_admission_open(), "Refusing daemon-reload while admission is open")
        for host in HOSTS:
            self.transports[host].daemon_reload()
        return True

    def probe(self, payload) -> bool:
        self._load_verified_manifest()
        exact_keys(payload, ROLES)
        # Validate that payload matches either manifest["previous"] or manifest["candidate"].
        prev_paths = {role: self.manifest["previous"][role]["path"] for role in ROLES}
        cand_paths = {role: self.manifest["candidate"][role]["path"] for role in ROLES}
        require(
            payload == prev_paths or payload == cand_paths,
            "Probe paths do not match verified previous or candidate release",
        )
        # Verify gateway symlink resolves to the probed gateway path.
        gateway_link = absolute_path(self.manifest["gateway_link"])
        require(
            str(gateway_link.resolve(strict=True)) == payload["gateway"],
            "Gateway link does not resolve to probed gateway release",
        )

        # Observe current state without mutating it.
        state = self.observe()

        # Verify gateway health & TLS peer identity when gateway is active.
        if state["units"]["gateway"]["active"] and self.gateway_health_probe is not None:
            probe_https_health(
                url=self.gateway_health_probe["url"],
                ca_file=self.gateway_health_probe["ca_file"],
                expected_peer_hostname=self.gateway_health_probe["expected_peer_hostname"],
                expected_service=self.gateway_health_probe["expected_service"],
            )

        # Verify broker socket wiring & TLS peer identity when broker_socket is active.
        if state["units"]["broker_socket"]["active"]:
            sock_meta = state["broker_socket"]
            require(sock_meta is not None, "Active broker_socket has no filesystem socket")
            require(sock_meta["mode"] == 0o600, "Active broker socket mode must be 0600")
            if self.broker_tls_probe is not None:
                verify_tls_peer_identity(
                    host=self.broker_tls_probe["host"],
                    port=self.broker_tls_probe["port"],
                    ca_file=self.broker_tls_probe["ca_file"],
                    expected_peer_hostname=self.broker_tls_probe["expected_peer_hostname"],
                )
        else:
            require(state["broker_socket"] is None, "Inactive broker_socket still has filesystem socket")

        return True

    def dispatch(self, operation: str, payload):
        if operation == "observe":
            require(payload is None, "observe expects null payload")
            return self.observe()
        if operation == "admission":
            return self.admission(payload)
        if operation == "drain":
            require(payload is None, "drain expects null payload")
            return self.drain()
        if operation == "active":
            return self.set_active(payload)
        if operation == "enabled":
            return self.set_enabled(payload)
        if operation == "reload":
            require(payload is None, "reload expects null payload")
            return self.reload()
        if operation == "probe":
            return self.probe(payload)
        raise ControllerError(f"Unsupported controller operation: {operation!r}")


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, default=None)
    parser.add_argument("operation", choices=("observe", "admission", "drain", "active", "enabled", "reload", "probe"))
    args = parser.parse_args(argv)

    config_path = args.config
    if config_path is None:
        env_path = os.environ.get("AUTONOMY_CUTOVER_CONTROLLER_CONFIG")
        if not env_path:
            sys.stderr.write("Missing --config or AUTONOMY_CUTOVER_CONTROLLER_CONFIG\n")
            return 2
        config_path = Path(env_path)

    try:
        config_path = absolute_path(str(config_path))
        config = json.loads(config_path.read_text(encoding="utf-8"))
        payload = json.load(sys.stdin)
        controller = RealCutoverController(config)
        result = controller.dispatch(args.operation, payload)
    except (TransportError, ControllerError, ValueError, OSError) as exc:
        sys.stderr.write(f"{exc}\n")
        return 1

    json.dump(result, sys.stdout)
    sys.stdout.write("\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
