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

