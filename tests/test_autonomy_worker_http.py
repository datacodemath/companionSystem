from contextlib import contextmanager
import importlib.util
from types import SimpleNamespace

from fastapi import FastAPI
from fastapi.testclient import TestClient
import httpx
import pytest

from profile_os.autonomy_mcp import GatewayError
from profile_os.autonomy_worker_http import WorkerGrant, WorkerGatewayClient, install_worker_routes

spec=importlib.util.spec_from_file_location("worker_http_canonical_io","/home/agent/work/task-system-autonomy-executor/io_models.py")
models=importlib.util.module_from_spec(spec);spec.loader.exec_module(models)


class Service:
    calls=0
    @contextmanager
    def connect(self):
        class Conn:
            def execute(self,*_):
                return SimpleNamespace(fetchone=lambda:{"project_id":"project","environment":"pilot"})
        yield Conn()
    def load_turn_task(self,value):
        self.calls+=1
        return models.TaskInput(task_id=value.task_id,objective="fixture",repository="repo",branch="main",
                                deliverable="fixture",acceptance_criteria=["fixture"]),"trace"


def app_for(project="project"):
    app=FastAPI();service=Service()
    grant=WorkerGrant("pilot","worker-owner",frozenset({project}),frozenset({"load_turn_task"}))
    install_worker_routes(app,service=service,settings=None,
        grants={("pilot","provider"):grant},canonical_task_model=models.TaskInput,
        canonical_output_model=models.TaskOutput,
        binding_matcher=lambda settings,token:SimpleNamespace(route="pilot",worker_id="provider") if token=="worker-only" else None)
    return app,service


def packet():
    return {"arguments":{"value":{"project_id":"project","task_id":"task","run_id":"run",
        "root_run_id":"run","depth":0,"turn":0,"result_refs":[]}}}


def test_model_capability_cannot_use_private_worker_rpc():
    app,service=app_for()
    with TestClient(app) as client:
        assert client.post('/autonomy-worker/load_turn_task',json=packet()).status_code==403
        assert client.post('/autonomy-worker/load_turn_task',json=packet(),headers={"Authorization":"Bearer model-turn-capability"}).status_code==403
        assert client.post('/autonomy-worker/seed_project',json=packet(),headers={"Authorization":"Bearer worker-only"}).status_code==403
    assert service.calls==0


def test_worker_project_scope_and_successful_canonical_read():
    app,service=app_for("other-project")
    with TestClient(app) as client:
        assert client.post('/autonomy-worker/load_turn_task',json=packet(),headers={"Authorization":"Bearer worker-only"}).status_code==403
    assert service.calls==0
    app,service=app_for()
    with TestClient(app) as client:
        reply=client.post('/autonomy-worker/load_turn_task',json=packet(),headers={"Authorization":"Bearer worker-only"})
        assert reply.status_code==200
        assert reply.json()["result"]["task"]["task_id"]=="task"
    assert service.calls==1


def test_worker_principal_is_not_request_controlled():
    app,service=app_for();data=packet();data["arguments"]["principal_id"]="owner"
    with TestClient(app) as client:
        assert client.post('/autonomy-worker/load_turn_task',json=data,headers={"Authorization":"Bearer worker-only"}).status_code==403
    assert service.calls==0


def test_lost_worker_write_ack_is_indeterminate_and_never_retried():
    calls=[]
    def lost(request):
        calls.append(request)
        raise httpx.ReadTimeout("fixture lost acknowledgement")
    client=WorkerGatewayClient("https://127.0.0.1:30889","worker-only",
        canonical_task_model=models.TaskInput,transport=httpx.MockTransport(lost))
    try:
        with pytest.raises(GatewayError) as error:
            client.authorize_provider_launch(attempt_id="attempt")
        assert error.value.code=="indeterminate"
        assert len(calls)==1
    finally:client.close()
