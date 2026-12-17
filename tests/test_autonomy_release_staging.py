"""Offline regression for the candidate release CLI and its verification boundary."""

import hashlib
import json
import os
import subprocess
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[1] / "ops/autonomy-source/stage-vps-release.sh"
MANIFEST = "release-manifest.json"
ROLE_FILES = {
    "gateway": ("profile_os/autonomy_pilot.py", "ops/autonomy-pilot/requirements.lock"),
    "vps-executor-source": ("io_models.py", "vendor/task-system-executor/executor_slice_01/contracts.py"),
    "worker": ("autonomy_worker_runtime.py", "io_models.py"),
    "trusted-executor": (
        "codex_executor_service.py", "codex_container_execution.py",
        "systemd/autonomy-v1-turn-broker.socket",
    ),
}


def git(repo, *args):
    return subprocess.check_output(["git", "-C", repo, *args], text=True).strip()


@pytest.fixture(scope="module")
def sources(tmp_path_factory):
    repo = tmp_path_factory.mktemp("release-source")
    git(repo, "init", "-q")
    git(repo, "config", "user.name", "Release Fixture")
    git(repo, "config", "user.email", "fixture@example.invalid")
    git(repo, "config", "core.filemode", "true")
    pins = {}
    for role, files in ROLE_FILES.items():
        for name in files:
            path = repo / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(f"{role}\n")
        executable = repo / "tool.sh"
        executable.write_text("#!/bin/sh\n")
        executable.chmod(0o755)
        git(repo, "add", ".")
        git(repo, "commit", "-qm", role)
        pins[role] = git(repo, "rev-parse", "HEAD")
    (repo / "io_models.py").write_text("dirty worktree\n")
    (repo / "untracked").touch()
    return repo, pins


def cli(*args):
    return subprocess.run(["bash", SCRIPT, *args], capture_output=True, text=True)


def stage_args(repo, pins, output):
    args = ["--candidate", "--output", output]
    for role, revision in pins.items():
        args.extend([f"--{role}", repo, revision])
    return args


def stage(sources, output):
    result = cli(*stage_args(*sources, output))
    assert result.returncode == 0, result.stderr
    digest, filename = result.stdout.split()
    assert filename == MANIFEST
    return digest


def test_candidate_pins_and_archive_output_are_deterministic(sources, tmp_path):
    repo, pins = sources
    first, second = tmp_path / "first", tmp_path / "second"
    digest = stage(sources, first)
    previous_umask = os.umask(0o077)
    try:
        assert stage(sources, second) == digest
    finally:
        os.umask(previous_umask)
    encoded = (first / MANIFEST).read_bytes()
    assert (second / MANIFEST).read_bytes() == encoded
    assert hashlib.sha256(encoded).hexdigest() == digest
    manifest = json.loads(encoded)
    assert manifest["AUTONOMY_EXECUTOR_SOURCE"] == "source/task-system"
    assert set(manifest["roles"]) == set(pins)
    for role, source in manifest["roles"].items():
        assert source["commit"] == pins[role]
        assert source["tree"] == git(repo, "rev-parse", f"{pins[role]}^{{tree}}")
        archive = source["archive"]
        assert (first / archive).read_bytes() == (second / archive).read_bytes()
        assert manifest["entries"][archive]["sha256"] == hashlib.sha256(
            (first / archive).read_bytes()).hexdigest()
    assert (first / "source/task-system/io_models.py").read_text() == "vps-executor-source\n"
    assert (first / "source/worker/io_models.py").read_text() == "worker\n"
    assert (first / "source/trusted-executor/tool.sh").stat().st_mode & 0o777 == 0o755
    assert not list(first.rglob("untracked"))
    assert cli("--verify", first, digest).returncode == 0


@pytest.mark.parametrize("bad_pin", ["missing", "HEAD", "short", "unknown", "tree", "wrong_role"])
def test_candidate_rejects_missing_or_invalid_pins(sources, tmp_path, bad_pin):
    repo, pins = sources
    pins = pins.copy()
    role = "trusted-executor"
    if bad_pin == "missing":
        del pins[role]
    else:
        pins[role] = {
            "HEAD": "HEAD",
            "short": pins[role][:12],
            "unknown": "f" * 40,
            "tree": git(repo, "rev-parse", f"{pins[role]}^{{tree}}"),
            "wrong_role": pins["gateway"],
        }[bad_pin]
    output = tmp_path / "release"
    assert cli(*stage_args(repo, pins, output)).returncode != 0
    assert not output.exists()


@pytest.mark.parametrize("tamper", ["file", "mode", "missing", "extra", "symlink", "archive", "manifest"])
def test_candidate_verification_fails_closed(sources, tmp_path, tamper):
    output = tmp_path / "release"
    digest = stage(sources, output)
    file = output / "app/profile_os/autonomy_pilot.py"
    if tamper == "file":
        file.write_text("changed\n")
    elif tamper == "mode":
        file.chmod(0o755)
    elif tamper == "missing":
        file.unlink()
    elif tamper == "extra":
        (output / "source/extra").mkdir()
    elif tamper == "symlink":
        expected = file.read_bytes()
        external = tmp_path / "external"
        external.write_bytes(expected)
        file.unlink()
        file.symlink_to(external)
    elif tamper == "archive":
        with (output / "archives/worker.tar.gz").open("ab") as archive:
            archive.write(b"changed")
    else:
        manifest = output / MANIFEST
        manifest.write_bytes(manifest.read_bytes() + b"\n")
    result = cli("--verify", output, digest)
    assert result.returncode != 0
    assert "mismatch" in result.stderr or "unexpected file type" in result.stderr


def test_candidate_does_not_replace_an_existing_output(sources, tmp_path):
    output = tmp_path / "release"
    output.mkdir()
    sentinel = output / "keep"
    sentinel.touch()
    assert cli(*stage_args(*sources, output)).returncode != 0
    assert list(output.iterdir()) == [sentinel]


def test_candidate_rejects_archive_omissions_and_removes_partial_output(sources, tmp_path):
    repo = tmp_path / "checkout"
    original, pins = sources
    subprocess.run(["git", "clone", "-q", original, repo], check=True)
    (repo / ".gitattributes").write_text("io_models.py export-ignore\n")
    git(repo, "add", ".gitattributes")
    git(repo, "-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid",
        "commit", "-qm", "exclude a pinned path")
    pins = {**pins, "trusted-executor": git(repo, "rev-parse", "HEAD")}
    output = tmp_path / "release"
    result = cli(*stage_args(repo, pins, output))
    assert result.returncode != 0
    assert "archive omitted pinned paths: io_models.py" in result.stderr
    assert not output.exists()


def test_gateway_requires_paired_split_permission_revisions(sources, tmp_path):
    original, pins = sources
    repo = tmp_path / "source"
    git(original, "clone", "-q", str(original), str(repo))
    lock = repo / "ops/autonomy-source/paired-revisions.json"
    lock.parent.mkdir(parents=True)
    lock.write_text(json.dumps({role: pins[role] for role in ("worker", "trusted-executor")}))
    git(repo, "add", ".")
    git(repo, "-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid",
        "commit", "-qm", "Require paired worker and executor")
    pins = dict(pins, gateway=git(repo, "rev-parse", "HEAD"))
    good = tmp_path / "good"
    digest = stage((repo, pins), good)
    assert cli("--verify", good, digest).returncode == 0
    for role in ("worker", "trusted-executor"):
        output = tmp_path / role
        # The alternate revision contains the required files for either role.
        result = cli(*stage_args(repo, {**pins, role: pins["gateway"]}, output))
        assert result.returncode != 0
        assert f"{role}: incompatible with gateway paired revisions" in result.stderr
        assert not output.exists()
