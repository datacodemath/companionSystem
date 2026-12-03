"""One-use trigger ACK fault for a single isolated pilot gateway process."""

from __future__ import annotations

from collections.abc import Callable
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import re
import stat
from threading import Lock
from typing import Any
from uuid import UUID


_MAX_BYTES = 4096
_MAX_TTL = timedelta(minutes=15)
_FAULT = "native_trigger_ack_discarded"
_CONFIG_KEYS = {"schema_version", "project_id", "task_id", "expires_at"}
_BINDING_KEYS = ("project_id", "task_id", "logical_run_id", "idempotency_key")
_PROOF_KEYS = {*_BINDING_KEYS, "schema_version", "native_run_id", "fault"}
_UTC_TIMESTAMP = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?Z")


class NativeAckDiscarded(RuntimeError):
    """The native trigger ACK was withheld and its evidence is on disk."""


def _is_uuid(value: Any) -> bool:
    if not isinstance(value, str):
        return False
    try:
        return str(UUID(value)) == value.lower()
    except ValueError:
        return False


def _nonempty_string(value: Any) -> bool:
    return isinstance(value, str) and bool(value.strip())


@contextmanager
def _private_directory(namespace: Path):
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    fd = os.open("/", flags)
    try:
        try:
            for name in namespace.parts[1:]:
                child = os.open(name, flags, dir_fd=fd)
                os.close(fd)
                fd = child
            info = os.fstat(fd)
        except OSError as exc:
            raise RuntimeError("unsafe or inaccessible fault namespace") from exc
        if info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o700:
            raise RuntimeError("fault namespace must be gateway-owned with mode 0700")
        yield fd
    finally:
        os.close(fd)


def _unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


def _read_private_json(dir_fd: int, name: str) -> dict[str, Any]:
    fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=dir_fd)
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(stream.fileno())
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
                or stat.S_IMODE(info.st_mode) != 0o600 or info.st_nlink != 1):
            raise RuntimeError("fault files must be gateway-owned regular 0600 files with one link")
        data = stream.read(_MAX_BYTES + 1)
    if len(data) > _MAX_BYTES:
        raise RuntimeError("fault file exceeds the size limit")
    try:
        result = json.loads(data.decode("utf-8"), object_pairs_hook=_unique_object)
    except (ValueError, RecursionError) as exc:
        raise RuntimeError("invalid fault JSON") from exc
    if not isinstance(result, dict):
        raise RuntimeError("fault JSON must be an object")
    return result


def _schema(value: dict[str, Any], keys: set[str]) -> bool:
    return (set(value) == keys and type(value["schema_version"]) is int
            and value["schema_version"] == 1)


def _load_config(dir_fd: int, name: str) -> tuple[str, str, datetime]:
    try:
        value = _read_private_json(dir_fd, name)
    except OSError as exc:
        raise RuntimeError("unsafe or inaccessible fault config") from exc
    if (not _schema(value, _CONFIG_KEYS) or not _is_uuid(value["project_id"])
            or not _is_uuid(value["task_id"])):
        raise RuntimeError("invalid fault config schema")
    expiry = value["expires_at"]
    if not isinstance(expiry, str) or not _UTC_TIMESTAMP.fullmatch(expiry):
        raise RuntimeError("fault expiry must be a UTC timestamp ending in Z")
    try:
        expires_at = datetime.fromisoformat(expiry)
    except ValueError as exc:
        raise RuntimeError("invalid fault expiry timestamp") from exc
    return value["project_id"], value["task_id"], expires_at


def _load_proof(dir_fd: int, name: str) -> dict[str, Any] | None:
    try:
        proof = _read_private_json(dir_fd, name)
    except FileNotFoundError:
        return None
    except (OSError, RuntimeError) as exc:
        raise RuntimeError("corrupt or unsafe used fault proof") from exc
    if (not _schema(proof, _PROOF_KEYS) or proof["fault"] != _FAULT
            or not all(_is_uuid(proof[key]) for key in _BINDING_KEYS[:3])
            or not _nonempty_string(proof["idempotency_key"])
            or not _nonempty_string(proof["native_run_id"])):
        raise RuntimeError("corrupt used fault proof schema")
    return proof


def _write_proof(dir_fd: int, name: str, proof: dict[str, Any]) -> None:
    payload = (json.dumps(proof, separators=(",", ":"), sort_keys=True) + "\n").encode("utf-8")
    if len(payload) > _MAX_BYTES:
        raise RuntimeError("used fault proof exceeds the size limit")
    try:
        fd = os.open(name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=dir_fd)
        with os.fdopen(fd, "wb") as stream:
            os.fchmod(stream.fileno(), 0o600)
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        os.fsync(dir_fd)
    except OSError as exc:
        raise RuntimeError("could not persist used fault proof") from exc


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def install_native_ack_fault(
    adapter: Any, *, fault_file: Path, namespace: Path,
    scope_check: Callable[[str, str], bool], now: Callable[[], datetime] = _utc_now,
) -> None:
    """Withhold one scoped ACK after its exact native run ID is persisted.

    The lock spans the check, native call and proof write within this adapter.
    The pilot outbox owns reconciliation after an ambiguous dispatch, including
    a crash before this optional evidence file is durable.
    """
    if not namespace.is_absolute() or ".." in namespace.parts or fault_file.parent != namespace:
        raise ValueError("fault file must be inside an absolute namespace without '..'")
    proof_name = f"{fault_file.stem}.used.json"
    if not fault_file.name or proof_name == fault_file.name or ".." in fault_file.parts:
        raise ValueError("invalid fault file name")
    start_root = adapter.start_root
    lock = Lock()
    accepted = False

    def wrapped(*, logical_run_id: str, input_envelope: dict, idempotency_key: str) -> dict:
        nonlocal accepted
        args = dict(logical_run_id=logical_run_id, input_envelope=input_envelope,
                    idempotency_key=idempotency_key)
        with lock, _private_directory(namespace) as dir_fd:
            project_id, task_id, expires_at = _load_config(dir_fd, fault_file.name)
            remaining = expires_at - now()
            if remaining > _MAX_TTL:
                raise RuntimeError("fault expiry exceeds 15 minutes")
            if input_envelope.get("project_id") == project_id and input_envelope.get("task_id") == task_id:
                proof = _load_proof(dir_fd, proof_name)
                if proof is not None:
                    if (proof["project_id"], proof["task_id"], proof["logical_run_id"],
                            proof["idempotency_key"]) == (project_id, task_id, logical_run_id, idempotency_key):
                        raise NativeAckDiscarded("native trigger ACK already discarded for this binding")
                    raise RuntimeError("used fault proof conflicts with this root binding")
                if accepted:
                    raise RuntimeError("native trigger already returned without retained fault proof")
                if remaining > timedelta(0):
                    if (not _is_uuid(logical_run_id) or not _nonempty_string(idempotency_key)
                            or input_envelope.get("run_id") != logical_run_id
                            or input_envelope.get("root_run_id") != logical_run_id
                            or "parent_run_id" not in input_envelope or input_envelope["parent_run_id"] is not None
                            or input_envelope.get("depth") != 0 or input_envelope.get("turn") != 0
                            or input_envelope.get("result_refs") != [] or scope_check(project_id, task_id) is not True):
                        raise RuntimeError("invalid matching fault scope or root envelope")
                    result = start_root(**args)
                    accepted = True
                    native_id = result.get("native_run_id") if isinstance(result, dict) else None
                    if not _nonempty_string(native_id):
                        raise RuntimeError("native trigger returned an invalid run identity")
                    _write_proof(dir_fd, proof_name, {
                        "schema_version": 1, "project_id": project_id, "task_id": task_id,
                        "logical_run_id": logical_run_id, "native_run_id": native_id,
                        "idempotency_key": idempotency_key, "fault": _FAULT,
                    })
                    raise NativeAckDiscarded("native trigger ACK discarded after proof persisted")
        return start_root(**args)

    adapter.start_root = wrapped
