import importlib.util
import json
from pathlib import Path
import stat

import pytest


SCRIPT=Path(__file__).resolve().parents[1]/"ops/autonomy-pilot/smoke_no_provider.py"


def load_smoke(monkeypatch,path):
    monkeypatch.setenv("AUTONOMY_PILOT_PROJECT_ID","isolated-project")
    monkeypatch.setenv("AUTONOMY_SMOKE_EVIDENCE_FILE",str(path))
    spec=importlib.util.spec_from_file_location("smoke_no_provider_fixture",SCRIPT)
    module=importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_admission_evidence_is_durable_private_and_immutable(tmp_path,monkeypatch):
    path=tmp_path/"smoke"/"admission.json"
    smoke=load_smoke(monkeypatch,path)
    task={"task_id":"task-1","objective":"fixture","repository":"repo","branch":"main","base_commit":"a"*40}
    prepared=smoke.prepare_admission_evidence(request_key="no-provider-request-1",
        project_id="isolated-project",persona="trace",task=task)
    assert json.loads(path.read_text())=={**prepared}
    assert stat.S_IMODE(path.stat().st_mode)==0o600
    replay=smoke.prepare_admission_evidence(request_key="no-provider-new-request",
        project_id="isolated-project",persona="trace",task={**task,"task_id":"task-2"})
    assert replay["request_key"]==prepared["request_key"] and replay["task"]["task_id"]=="task-1"
    submitted=smoke.persist_submitted_run(replay,"run-1")
    assert json.loads(path.read_text())==submitted and submitted["state"]=="submitted"
    with pytest.raises(RuntimeError,match="different run ID"):
        smoke.persist_submitted_run(submitted,"run-2")


def test_admission_evidence_can_be_disabled(monkeypatch,tmp_path):
    monkeypatch.delenv("AUTONOMY_SMOKE_EVIDENCE_FILE",raising=False)
    smoke=load_smoke(monkeypatch,tmp_path/"unused.json")
    monkeypatch.setattr(smoke,"EVIDENCE_FILE",None)
    task={"task_id":"task","objective":"fixture"}
    prepared=smoke.prepare_admission_evidence(request_key="no-provider-request",
        project_id="isolated-project",persona="trace",task=task)
    assert smoke.persist_submitted_run(prepared,"run")["run_id"]=="run"
    assert not (tmp_path/"unused.json").exists()
