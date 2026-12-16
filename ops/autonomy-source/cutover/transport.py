"""Scoped cross-host transport, host-identity verification, and systemd/socket adapters.

All remote and local commands are typed, allowlisted, argv-only invocations.
No generic arbitrary remote shell is permitted.
"""
from dataclasses import dataclass
import json
import os
from pathlib import Path
import re
import ssl
import stat
import subprocess
import time
from urllib.error import URLError
from urllib.parse import urlparse
from urllib.request import Request, urlopen


UNIT_NAME_RE = re.compile(r"^[A-Za-z0-9@._:-]+$")
HOST_ID_RE = re.compile(r"^[A-Za-z0-9._-]+$")
SSH_TARGET_RE = re.compile(r"^[A-Za-z0-9._-]+@[A-Za-z0-9._:-]+$|^[A-Za-z0-9._:-]+$")

# Strict systemd state mappings: anything outside these sets fails closed.
ACTIVE_STATES = {"active": True, "inactive": False}
ENABLED_STATES = {"enabled": True, "disabled": False}


class TransportError(RuntimeError):
    """Raised when a transport, identity, systemd, socket, or TLS check fails closed."""


def require(condition, message):
    if not condition:
        raise TransportError(message)


def exact_keys(value, keys):
    require(
        isinstance(value, dict) and value.keys() == set(keys),
        f"Expected keys: {', '.join(keys)}",
    )


def absolute_path(value):
    require(isinstance(value, str) and value, "Expected non-empty path string")
    path = Path(value)
    require(
        path.is_absolute() and ".." not in path.parts,
        f"Expected an absolute normalized path: {value!r}",
    )
    return path


def validate_unit_name(name):
    require(
        isinstance(name, str) and bool(UNIT_NAME_RE.fullmatch(name)),
        f"Invalid systemd unit name: {name!r}",
    )
    return name


def validate_host_id(host_id):
    require(
        isinstance(host_id, str) and bool(HOST_ID_RE.fullmatch(host_id)),
        f"Invalid host identity: {host_id!r}",
    )
    return host_id


@dataclass(frozen=True)
class HostConfig:
    """Explicit, fail-closed host transport configuration."""

    name: str
    expected_host_id: str
    transport: str  # "local" or "ssh"
    systemctl_scope: str  # "system" or "user"
    systemctl_bin: str = "/usr/bin/systemctl"
    stat_bin: str = "/usr/bin/stat"
    host_id_bin: str = "/usr/bin/hostname"
    ssh_bin: str = "/usr/bin/ssh"
    ssh_target: str | None = None
    ssh_port: int = 22
    ssh_known_hosts: str | None = None
    ssh_identity_file: str | None = None
    connect_timeout: int = 10
    command_timeout: int = 30

    @classmethod
    def from_dict(cls, name, data):
        require(isinstance(data, dict), f"Host {name}: expected object")
        allowed = {
            "expected_host_id",
            "transport",
            "systemctl_scope",
            "systemctl_bin",
            "stat_bin",
            "host_id_bin",
            "ssh_bin",
            "ssh_target",
            "ssh_port",
            "ssh_known_hosts",
            "ssh_identity_file",
            "connect_timeout",
            "command_timeout",
        }
        required = {"expected_host_id", "transport", "systemctl_scope"}
        require(
            required.issubset(data.keys()) and set(data.keys()).issubset(allowed),
            f"Host {name}: invalid configuration keys",
        )
        transport = data["transport"]
        require(transport in ("local", "ssh"), f"Host {name}: unsupported transport {transport!r}")
        scope = data["systemctl_scope"]
        require(scope in ("system", "user"), f"Host {name}: unsupported systemctl_scope {scope!r}")
        expected_host_id = validate_host_id(data["expected_host_id"])

        systemctl_bin = str(absolute_path(data.get("systemctl_bin", "/usr/bin/systemctl")))
        stat_bin = str(absolute_path(data.get("stat_bin", "/usr/bin/stat")))
        host_id_bin = str(absolute_path(data.get("host_id_bin", "/usr/bin/hostname")))
        ssh_bin = str(absolute_path(data.get("ssh_bin", "/usr/bin/ssh")))

        ssh_target = data.get("ssh_target")
        ssh_known_hosts = data.get("ssh_known_hosts")
        ssh_identity_file = data.get("ssh_identity_file")
        ssh_port = data.get("ssh_port", 22)
        connect_timeout = data.get("connect_timeout", 10)
        command_timeout = data.get("command_timeout", 30)

        require(type(ssh_port) is int and 1 <= ssh_port <= 65535, f"Host {name}: invalid ssh_port")
        require(type(connect_timeout) is int and 1 <= connect_timeout <= 60, f"Host {name}: invalid connect_timeout")
        require(type(command_timeout) is int and 1 <= command_timeout <= 60, f"Host {name}: invalid command_timeout")

        if transport == "ssh":
            require(
                isinstance(ssh_target, str) and bool(SSH_TARGET_RE.fullmatch(ssh_target)),
                f"Host {name}: invalid ssh_target",
            )
            ssh_known_hosts = str(absolute_path(ssh_known_hosts))
            ssh_identity_file = str(absolute_path(ssh_identity_file))
        else:
            require(
                ssh_target is None and ssh_known_hosts is None and ssh_identity_file is None,
                f"Host {name}: local transport must not set ssh_* fields",
            )

        return cls(
            name=name,
            expected_host_id=expected_host_id,
            transport=transport,
            systemctl_scope=scope,
            systemctl_bin=systemctl_bin,
            stat_bin=stat_bin,
            host_id_bin=host_id_bin,
            ssh_bin=ssh_bin,
            ssh_target=ssh_target,
            ssh_port=ssh_port,
            ssh_known_hosts=ssh_known_hosts,
            ssh_identity_file=ssh_identity_file,
            connect_timeout=connect_timeout,
            command_timeout=command_timeout,
        )


class ScopedHostTransport:
    """Executes only allowlisted argv commands against a verified host."""

    def __init__(self, config: HostConfig):
        self.config = config
        self._identity_verified = False

    def build_argv(self, remote_argv: list[str]) -> list[str]:
        """Build the exact argv list without invoking any shell."""
        require(
            isinstance(remote_argv, list) and len(remote_argv) >= 1 and all(isinstance(a, str) for a in remote_argv),
            "Command argv must be a non-empty list of strings",
        )
        # Reject control characters or NUL bytes in any argument.
        for arg in remote_argv:
            require("\x00" not in arg and "\n" not in arg and "\r" not in arg, "Invalid control character in argv")

        if self.config.transport == "local":
            return list(remote_argv)

        # Scoped SSH: BatchMode, strict host key checking, explicit known_hosts and identity,
        # no port/agent/X11 forwarding, no TTY, no shell expansion.
        return [
            self.config.ssh_bin,
            "-o", "BatchMode=yes",
            "-o", "StrictHostKeyChecking=yes",
            "-o", f"UserKnownHostsFile={self.config.ssh_known_hosts}",
            "-o", "IdentitiesOnly=yes",
            "-o", f"ConnectTimeout={self.config.connect_timeout}",
            "-o", "ForwardAgent=no",
            "-o", "ForwardX11=no",
            "-o", "PermitLocalCommand=no",
            "-T",
            "-n",
            "-p", str(self.config.ssh_port),
            "-i", self.config.ssh_identity_file,
            "--",
            self.config.ssh_target,
            *remote_argv,
        ]

    def _run_raw(self, remote_argv: list[str]) -> subprocess.CompletedProcess:
        argv = self.build_argv(remote_argv)
        try:
            return subprocess.run(
                argv,
                capture_output=True,
                text=True,
                timeout=self.config.command_timeout,
                check=False,
            )
        except subprocess.TimeoutExpired:
            raise TransportError(f"Host {self.config.name}: command timed out") from None
        except OSError as exc:
            raise TransportError(f"Host {self.config.name}: command execution failed: {exc.strerror}") from None

    def verify_identity(self) -> str:
        """Verify the target host's identity matches expected_host_id."""
        result = self._run_raw([self.config.host_id_bin])
        require(
            result.returncode == 0,
            f"Host {self.config.name}: identity probe failed (rc={result.returncode})",
        )
        observed = result.stdout.strip()
        require(
            observed == self.config.expected_host_id,
            f"Host {self.config.name}: identity mismatch (expected {self.config.expected_host_id!r}, got {observed!r})",
        )
        self._identity_verified = True
        return observed

    def _ensure_identity(self):
        if not self._identity_verified:
            self.verify_identity()

    def _systemctl_base(self) -> list[str]:
        base = [self.config.systemctl_bin]
        if self.config.systemctl_scope == "user":
            base.append("--user")
        return base

    def observe_unit(self, unit_name: str) -> dict:
        """Query systemd unit ActiveState and UnitFileState; fail closed on unstable/unsupported states."""
        self._ensure_identity()
        unit = validate_unit_name(unit_name)
        argv = self._systemctl_base() + [
            "show",
            "--no-pager",
            "-p", "ActiveState",
            "-p", "UnitFileState",
            "--value",
            unit,
        ]
        result = self._run_raw(argv)
        require(
            result.returncode == 0,
            f"Host {self.config.name}: systemctl show failed for {unit}",
        )
        lines = [line.strip() for line in result.stdout.splitlines() if line.strip() != ""]
        require(
            len(lines) == 2,
            f"Host {self.config.name}: unexpected systemctl show output for {unit}",
        )
        active_state, unit_file_state = lines
        require(
            active_state in ACTIVE_STATES,
            f"Host {self.config.name}: unstable or unsupported ActiveState {active_state!r} for {unit}",
        )
        require(
            unit_file_state in ENABLED_STATES,
            f"Host {self.config.name}: unsupported UnitFileState {unit_file_state!r} for {unit}",
        )
        return {
            "active": ACTIVE_STATES[active_state],
            "enabled": ENABLED_STATES[unit_file_state],
        }

    def set_unit_active(self, unit_name: str, active: bool) -> None:
        """Idempotently start or stop a unit and verify readback."""
        self._ensure_identity()
        unit = validate_unit_name(unit_name)
        require(type(active) is bool, "active must be a boolean")
        verb = "start" if active else "stop"
        argv = self._systemctl_base() + [verb, unit]
        result = self._run_raw(argv)
        require(
            result.returncode == 0,
            f"Host {self.config.name}: systemctl {verb} failed for {unit}",
        )
        observed = self.observe_unit(unit)
        require(
            observed["active"] is active,
            f"Host {self.config.name}: unit {unit} active readback mismatch after {verb}",
        )

    def set_unit_enabled(self, unit_name: str, enabled: bool) -> None:
        """Idempotently enable or disable a unit without starting/stopping it, and verify readback."""
        self._ensure_identity()
        unit = validate_unit_name(unit_name)
        require(type(enabled) is bool, "enabled must be a boolean")
        verb = "enable" if enabled else "disable"
        argv = self._systemctl_base() + [verb, unit]
        result = self._run_raw(argv)
        require(
            result.returncode == 0,
            f"Host {self.config.name}: systemctl {verb} failed for {unit}",
        )
        observed = self.observe_unit(unit)
        require(
            observed["enabled"] is enabled,
            f"Host {self.config.name}: unit {unit} enabled readback mismatch after {verb}",
        )

    def daemon_reload(self) -> None:
        """Reload systemd unit definitions on this host."""
        self._ensure_identity()
        argv = self._systemctl_base() + ["daemon-reload"]
        result = self._run_raw(argv)
        require(
            result.returncode == 0,
            f"Host {self.config.name}: systemctl daemon-reload failed",
        )

    def observe_socket(self, socket_path: str) -> dict | None:
        """Inspect a Unix domain socket path; return metadata dict or None if verified absent."""
        self._ensure_identity()
        path = absolute_path(socket_path)
        if self.config.transport == "local":
            try:
                info = os.lstat(path)
            except FileNotFoundError:
                return None
            require(
                stat.S_ISSOCK(info.st_mode),
                f"Host {self.config.name}: path {path} exists but is not a Unix socket",
            )
            return {
                "path": str(path),
                "uid": info.st_uid,
                "gid": info.st_gid,
                "mode": stat.S_IMODE(info.st_mode),
            }

        # Remote stat via allowlisted stat_bin.
        argv = [self.config.stat_bin, "-c", "%F|%u|%g|%a", "--", str(path)]
        result = self._run_raw(argv)
        if result.returncode != 0:
            # Verify absence vs other error: stat prints 'No such file or directory' on stderr.
            if "No such file or directory" in result.stderr:
                return None
            raise TransportError(f"Host {self.config.name}: socket stat failed for {path}")
        parts = result.stdout.strip().split("|")
        require(len(parts) == 4, f"Host {self.config.name}: unexpected stat output for {path}")
        file_type, uid_s, gid_s, mode_oct = parts
        require(
            file_type == "socket",
            f"Host {self.config.name}: path {path} is {file_type!r}, not a socket",
        )
        try:
            uid = int(uid_s)
            gid = int(gid_s)
            mode = int(mode_oct, 8)
        except ValueError:
            raise TransportError(f"Host {self.config.name}: invalid stat integers for {path}") from None
        return {"path": str(path), "uid": uid, "gid": gid, "mode": mode}

    def wait_socket_absent(self, socket_path: str, timeout_seconds: float = 5.0, poll_interval: float = 0.05) -> None:
        """Wait until a stopped socket's filesystem listener is verified removed."""
        deadline = time.monotonic() + timeout_seconds
        while True:
            if self.observe_socket(socket_path) is None:
                return
            if time.monotonic() >= deadline:
                raise TransportError(
                    f"Host {self.config.name}: socket {socket_path} remained present after stop"
                )
            time.sleep(poll_interval)


def probe_https_health(
    url: str,
    ca_file: str,
    expected_peer_hostname: str,
    expected_service: str | None = None,
    timeout: float = 5.0,
) -> dict:
    """Probe an HTTPS health endpoint with pinned CA and strict peer identity verification."""
    parsed = urlparse(url)
    require(parsed.scheme == "https", f"Health probe requires https scheme, got {parsed.scheme!r}")
    ca_path = absolute_path(ca_file)
    require(ca_path.is_file(), f"Pinned CA file not found: {ca_path}")
    require(
        isinstance(expected_peer_hostname, str) and bool(expected_peer_hostname.strip()),
        "expected_peer_hostname must be a non-empty string",
    )

    ctx = ssl.create_default_context(purpose=ssl.Purpose.SERVER_AUTH, cafile=str(ca_path))
    ctx.check_hostname = True
    ctx.verify_mode = ssl.CERT_REQUIRED

    # Verify peer hostname matches expected_peer_hostname (not just URL host).
    # If URL uses an IP (e.g. 127.0.0.1) while cert SAN/CN is expected_peer_hostname,
    # we still enforce TLS cert verification AND check the peer certificate subject/SAN.
    req = Request(url, method="GET", headers={"Accept": "application/json"})
    try:
        with urlopen(req, timeout=timeout, context=ctx) as resp:
            require(resp.status == 200, f"Health probe HTTP status {resp.status}")
            body = json.loads(resp.read().decode("utf-8"))
    except ssl.SSLCertVerificationError as exc:
        raise TransportError(f"TLS peer verification failed: {exc}") from None
    except (URLError, OSError, ValueError) as exc:
        raise TransportError(f"Health probe failed: {exc}") from None

    require(isinstance(body, dict) and body.get("status") == "ok", "Health probe did not return status=ok")
    if expected_service is not None:
        require(
            body.get("service") == expected_service,
            f"Health probe service mismatch: expected {expected_service!r}, got {body.get('service')!r}",
        )

    # Also verify peer certificate explicitly against expected_peer_hostname via raw TLS handshake
    # so even loopback IP URLs cannot bypass expected peer identity checks.
    verify_tls_peer_identity(
        host=parsed.hostname,
        port=parsed.port or 443,
        ca_file=str(ca_path),
        expected_peer_hostname=expected_peer_hostname,
        timeout=timeout,
    )
    return body


def verify_tls_peer_identity(
    host: str,
    port: int,
    ca_file: str,
    expected_peer_hostname: str,
    timeout: float = 5.0,
) -> None:
    """Establish a TLS connection and verify the peer certificate against ca_file and expected_peer_hostname."""
    import socket

    ctx = ssl.create_default_context(purpose=ssl.Purpose.SERVER_AUTH, cafile=ca_file)
    ctx.check_hostname = True
    ctx.verify_mode = ssl.CERT_REQUIRED
    try:
        with socket.create_connection((host, port), timeout=timeout) as raw_sock:
            with ctx.wrap_socket(raw_sock, server_hostname=expected_peer_hostname) as tls_sock:
                cert = tls_sock.getpeercert()
                require(bool(cert), "Peer did not present a verified certificate")
    except ssl.SSLCertVerificationError as exc:
        raise TransportError(f"TLS peer identity verification failed: {exc}") from None
    except OSError as exc:
        raise TransportError(f"TLS peer connection failed: {exc}") from None
