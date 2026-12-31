from __future__ import annotations

import importlib.util
from pathlib import Path
from jsonschema import Draft202012Validator

import pytest

from profile_os.autonomy_mcp import AUTONOMY_TOOLS, AUTONOMY_TOOL_NAMES, AutonomyMCPGateway, GatewayError

model_path=Path("/home/agent/work/task-system-autonomy-executor/io_models.py")
spec=importlib.util.spec_from_file_location("autonomy_gateway_test_models",model_path)
models=importlib.util.module_from_spec(spec); spec.loader.exec_module(models)


class Service:
    def __init__(self): self.calls=[]
    def authorize(self,*args): self.calls.append(("authorize",args))
    def submit_task(self,*args): self.calls.append(("submit",args)); return {"run_id":"r1","state":"accepted"}
    def spawn_subtask(self,*args): self.calls.append(("spawn",args)); return {"run_id":"r2","state":"accepted"}
    def get_run_status(self,*args): return {"state":"running"}
    def list_runs(self,*args,**kwargs): return {"items":[],"next_cursor":None}
    def get_result(self,*args): return {"state":"running","retry_after_ms":1000}
    def get_project(self,*args): self.calls.append(("get_project",args)); return {"version":1}
    def checkpoint_project(self,*args,**kwargs): self.calls.append(("checkpoint_project",args,kwargs)); return {"version":2}
    def schedule_task(self,*args): return {"schedule_id":"s1","native_trigger_id":"native-s1","enabled":True}
    def get_metrics(self,*args,**kwargs): return {"runs":[]}


def valid_task(parent_id=None):
    return {"task_id":"t1","parent_id":parent_id,"objective":"build",
            "repository":"https://example.test/repo","branch":"main",
            "deliverable":"output","acceptance_criteria":["complete"]}


def test_exposes_all_mandatory_strict_tools():
    names={tool["name"] for tool in AUTONOMY_TOOLS}
    assert names==AUTONOMY_TOOL_NAMES
    assert {"submit_task","spawn_subtask","get_run_status","list_runs","get_result","schedule_task","get_metrics"} <= names
    assert {"cancel_run","disable_schedule","get_project","checkpoint_project"} <= names
    assert all(tool["inputSchema"]["additionalProperties"] is False for tool in AUTONOMY_TOOLS)


def test_publish_artifact_tool_exposes_exact_stage_detail_contracts():
    tool=next(t for t in AUTONOMY_TOOLS if t["name"]=="publish_artifact")
    validator=Draft202012Validator(tool["inputSchema"])
    base={"run_id":"r","body":"text","media_type":"text/plain","inputs":[]}
    good={**base,"stage":"treatment","detail":{"playable_setup":"A witness returns."}}
    bad={**base,"stage":"treatment","detail":{"profile":"trace"}}
    assert validator.is_valid(good)
    assert not validator.is_valid(bad)
    assert not validator.is_valid({**good,"detail":{"playable_setup":"x","profile":"trace"}})


def test_submit_validates_canonical_input_and_uses_authenticated_principal():
    service=Service()
    gateway=AutonomyMCPGateway(service,task_input_model=models.TaskInput)
    output=gateway.call("principal-17","submit_task",{"project_id":"garden","persona":"trace",
        "task":valid_task(),"request_key":"a1"})
    assert output=={"run_id":"r1","state":"accepted"}
    assert service.calls[0]==("authorize",("principal-17","garden","submit","trace"))
    assert service.calls[1][0]=="submit"
    with pytest.raises(GatewayError) as err:
        gateway.call("principal-17","submit_task",{"project_id":"garden","persona":"trace",
            "task":{**valid_task(),"unexpected":"no"},"request_key":"a2"})
    assert err.value.code=="invalid_input"
    with pytest.raises(GatewayError,match="parent_id"):
        gateway.call("principal-17","submit_task",{"project_id":"garden","persona":"trace",
            "task":valid_task("parent"),"request_key":"a3"})


def test_spawn_requires_turn_capability_and_parent_task_binding():
    service=Service()
    denied=AutonomyMCPGateway(service,task_input_model=models.TaskInput)
    args={"parent_run_id":"r1","persona":"actor","task":valid_task("parent-task"),
          "depends_on":[],"request_key":"child-1"}
    with pytest.raises(GatewayError) as err: denied.call("principal-17","spawn_subtask",args)
    assert err.value.code=="expired_capability"
    allowed=AutonomyMCPGateway(service,task_input_model=models.TaskInput,
        turn_capability=lambda principal,parent:"scoped" if (principal,parent)==("principal-17","r1") else None)
    result=allowed.call("principal-17","spawn_subtask",args)
    assert result["run_id"]=="r2"
    assert service.calls[-1][0]=="spawn" and service.calls[-1][1][-1]=="scoped"


def test_broker_gateway_requires_exact_authenticated_capability_id():
    class BrokerService(Service):
        def broker_context(self,principal,session,run,turn,capability):
            self.calls.append(("broker_context",principal,session,run,turn,capability))
            return {"run_id":run,"project_id":"garden"}
        def assert_broker_run(self,*args,**kwargs): self.calls.append(("assert_broker_run",args,kwargs))
        def get_run_status(self,*args): return {"state":"running"}
    service=BrokerService()
    gateway=AutonomyMCPGateway(service,task_input_model=models.TaskInput,broker_only=True)
    args={"run_id":"run-a"}
    with pytest.raises(GatewayError,match="exact authenticated turn capability"):
        gateway.call("principal","get_run_status",args,"session-a","run-a",4)
    capability_id="a"*64
    result=gateway.call("principal","get_run_status",args,"session-a","run-a",4,capability_id)
    assert result=={"state":"running"}
    assert service.calls[0]==("broker_context","principal","session-a","run-a",4,capability_id)


@pytest.mark.parametrize("mode",["actor","editor",None])
def test_actor_editor_or_unknown_turn_cannot_read_checkpoint_or_delegate(mode):
    class BrokerService(Service):
        def broker_context(self,principal,session,run,turn,capability):
            return {"run_id":run,"project_id":"garden","profile_mode":mode}
        def spawn_subtask(self,*args,**kwargs): self.calls.append(("spawn",args,kwargs)); return {"run_id":"child"}
    service=BrokerService()
    gateway=AutonomyMCPGateway(service,task_input_model=models.TaskInput,broker_only=True,
        turn_capability=lambda *_args:"scoped")
    common=("principal","actor-session","run-a",1,"a"*64)
    calls=[
        ("get_project",{"project_id":"garden"}),
        ("checkpoint_project",{"project_id":"garden","expected_version":1,
            "checkpoint":{"goal":"private"},"open_questions":[],"next_action":"continue",
            "state":"active","artifact_refs":[],"request_key":"checkpoint"}),
        ("spawn_subtask",{"parent_run_id":"run-a","persona":"trace",
            "task":valid_task("parent"),"depends_on":[],"request_key":"delegate"}),
    ]
    for name,args in calls:
        with pytest.raises(GatewayError) as err:
            gateway.call(*common[:1],name,args,*common[1:])
        assert err.value.code=="forbidden"
    assert service.calls==[]


@pytest.mark.parametrize("mode",["conversation","workbench"])
def test_conversation_and_workbench_turn_can_read_checkpoint_and_delegate(mode):
    class BrokerService(Service):
        def broker_context(self,principal,session,run,turn,capability):
            return {"run_id":run,"project_id":"garden","profile_mode":mode}
        def spawn_subtask(self,*args,**kwargs): self.calls.append(("spawn",args,kwargs)); return {"run_id":"child"}
    service=BrokerService()
    gateway=AutonomyMCPGateway(service,task_input_model=models.TaskInput,broker_only=True,
        turn_capability=lambda *_args:"scoped")
    common=("principal","director-session","run-a",1,"b"*64)
    assert gateway.call(*common[:1],"get_project",{"project_id":"garden"},*common[1:])=={"version":1}
    checkpoint={"project_id":"garden","expected_version":1,"checkpoint":{"goal":"next"},
        "open_questions":[],"next_action":"continue","state":"active","artifact_refs":[],
        "request_key":"checkpoint"}
    assert gateway.call(*common[:1],"checkpoint_project",checkpoint,*common[1:])=={"version":2}
    child={"parent_run_id":"run-a","persona":"actor","task":valid_task("parent"),
        "depends_on":[],"request_key":"delegate"}
    assert gateway.call(*common[:1],"spawn_subtask",child,*common[1:])=={"run_id":"child"}
    assert [call[0] for call in service.calls]==["authorize","get_project","authorize","checkpoint_project","spawn"]


def test_list_projects_and_unscoped_list_runs():
    class ListService(Service):
        def list_projects(self, principal):
            self.calls.append(("list_projects", principal))
            return {"items": [{"project_id": "jobops"}]}
        def list_runs(self, principal, **filters):
            self.calls.append(("list_runs", principal, filters))
            return {"items": [], "next_cursor": None}
    service = ListService()
    gateway = AutonomyMCPGateway(service, task_input_model=models.TaskInput)
    assert "list_projects" in AUTONOMY_TOOL_NAMES
    assert gateway.call("principal", "list_projects", {}) == {"items": [{"project_id": "jobops"}]}
    assert gateway.call("principal", "list_runs", {}) == {"items": [], "next_cursor": None}
    assert service.calls == [("list_projects", "principal"), ("list_runs", "principal", {})]


def test_task_input_validation_error_lists_offending_fields():
    from pydantic import BaseModel, Field

    class StrictTask(BaseModel):
        task_id: str
        parent_id: str | None = None
        objective: str = Field(min_length=5)

    gateway = AutonomyMCPGateway(Service(), task_input_model=StrictTask)
    bad = valid_task()
    bad["objective"] = "hi"
    with pytest.raises(GatewayError) as exc:
        gateway.call("principal", "submit_task", {
            "project_id": "proj",
            "persona": "trace",
            "task": bad,
            "request_key": "req-bad-obj",
        })
    assert exc.value.code == "invalid_input"
    assert "objective" in str(exc.value)


def test_spawn_subtask_autofills_parent_id_when_omitted():
    class CaptureService(Service):
        def spawn_subtask(self, principal, parent_run_id, persona, child_task, depends_on, request_key, capability, **kwargs):
            self.calls.append(("spawn", child_task.parent_id, parent_run_id))
            return {"run_id": "child"}

    service = CaptureService()
    gateway = AutonomyMCPGateway(service, task_input_model=models.TaskInput, turn_capability=lambda p, r: "cap")
    child_task = valid_task(parent_id=None)
    result = gateway.call("principal", "spawn_subtask", {
        "parent_run_id": "run-parent-123",
        "persona": "hilo",
        "task": child_task,
        "depends_on": [],
        "request_key": "req-spawn-autofill",
    })
    assert result == {"run_id": "child"}
    assert service.calls == [("spawn", "run-parent-123", "run-parent-123")]


def test_broker_companion_files_read_only_and_traversal_blocked():
    from profile_os.autonomy_mcp import BROKER_TOOL_NAMES

    assert "list_files" in BROKER_TOOL_NAMES
    assert "read_file" in BROKER_TOOL_NAMES

    class FileBrokerService(Service):
        def broker_context(self, principal, session, run_id, turn_id, cap_id):
            return {
                "run_id": "r-trace-1",
                "project_id": "trace-tv",
                "persona": "trace",
                "profile_mode": "conversation",
                "commission_bound": True,
            }
        def list_companion_files(self, profile_id):
            self.calls.append(("list_files", profile_id))
            return {"profile_id": profile_id, "items": [{"filename": "muse_audio_features.md"}]}
        def read_companion_file(self, profile_id, filename):
            self.calls.append(("read_file", profile_id, filename))
            return {"profile_id": profile_id, "filename": filename, "content": "# Muse"}

    service = FileBrokerService()
    broker = AutonomyMCPGateway(service, task_input_model=models.TaskInput, broker_only=True)
    cap = "a" * 64
    assert broker.call("p", "list_files", {}, "sess", "r-trace-1", 0, cap) == {
        "profile_id": "trace",
        "items": [{"filename": "muse_audio_features.md"}],
    }
    assert broker.call("p", "read_file", {"filename": "muse_audio_features.md"}, "sess", "r-trace-1", 0, cap) == {
        "profile_id": "trace",
        "filename": "muse_audio_features.md",
        "content": "# Muse",
    }
    assert service.calls == [
        ("list_files", "trace"),
        ("read_file", "trace", "muse_audio_features.md"),
    ]

    for bad_name in ("../SOUL.md", "sub/file.md", "a\\b.md"):
        with pytest.raises(GatewayError) as exc:
            broker.call("p", "read_file", {"filename": bad_name}, "sess", "r-trace-1", 0, cap)
        assert exc.value.code == "invalid_input"

    non_broker = AutonomyMCPGateway(service, task_input_model=models.TaskInput, broker_only=False)
    with pytest.raises(GatewayError) as exc:
        non_broker.call("p", "list_files", {})
    assert exc.value.code == "forbidden"


