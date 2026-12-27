from contextlib import contextmanager
import importlib.util
from types import SimpleNamespace

from fastapi import FastAPI
from fastapi.testclient import TestClient
import httpx
import pytest

from profile_os.autonomy_mcp import GatewayError
from profile_os.autonomy_checkpoint import CommitTurnOutcome
from profile_os.autonomy_worker_http import WorkerGrant, WorkerGatewayClient, install_worker_routes

spec=importlib.util.spec_from_file_location("worker_http_canonical_io","/home/agent/work/task-system-autonomy-executor/io_models.py")
models=importlib.util.module_from_spec(spec);spec.loader.exec_module(models)


class Service:
    calls=0
    stop_calls=[]
    binding_calls=[]
    pin_calls=[]
    context_calls=[]
    @contextmanager
    def connect(self):
        class Conn:
            def execute(self,query,*_):
                row={"run_id":"run"} if "FROM autonomy_attempts" in query else {"project_id":"project","environment":"pilot"}
                return SimpleNamespace(fetchone=lambda:row)
        yield Conn()
    def collect_turn_artifacts(self,attempt_id):
        return [{"attempt_id":attempt_id,"run_id":"run","stage":"actor","digest":"a"*64}]
    def load_turn_task(self,value):
        self.calls+=1
        return models.TaskInput(task_id=value.task_id,objective="fixture",repository="repo",branch="main",
                                deliverable="fixture",acceptance_criteria=["fixture"]),"trace"
    def load_turn_context(self,value):
        self.context_calls.append(vars(value))
        return {"committed_turn_replay":{"schema_version":1}}
    def check_attempt_stop(self,attempt_id):
        self.stop_calls.append(attempt_id)
        return {"stop_requested":False,"reason":None,"state":"running","root_state":"running",
                "admission_closed":False,"deadline_at":"2030-01-01T00:00:00+00:00","remaining_seconds":42}
    def bind_root_native(self,run_id,native_run_id):
        self.binding_calls.append((run_id,native_run_id))
        return {"run_id":run_id,"native_run_id":native_run_id,"state":"queued","replayed":False}
    def get_release_pins(self,run_id):
        self.pin_calls.append(run_id)
        return {"gateway_pin":"a"*40,"task_pin":"b"*40}


def app_for(project="project"):
    app=FastAPI();service=Service()
    grant=WorkerGrant("pilot","worker-owner",frozenset({project}),frozenset({"load_turn_task","collect_turn_artifacts"}))
    install_worker_routes(app,service=service,settings=None,
        grants={("pilot","provider"):grant},canonical_task_model=models.TaskInput,
        canonical_output_model=models.TaskOutput,
        binding_matcher=lambda settings,token:SimpleNamespace(route="pilot",worker_id="provider") if token=="worker-only" else None)
    return app,service


def packet():
    return {"arguments":{"value":{"project_id":"project","task_id":"task","run_id":"run",
        "root_run_id":"run","depth":0,"turn":0,"result_refs":[],"deadline_at":"2030-01-01T00:00:00Z"}}}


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


def test_native_attempt_registration_requires_its_explicit_worker_operation_grant():
    app,service=app_for()
    request={"arguments":{"run_id":"run","turn":0,
        "attempt_id":"00000000-0000-4000-8000-000000000001",
        "native_activity_id":"native-activity","coordinator_run_id":"native-coordinator"}}
    with TestClient(app) as client:
        response=client.post("/autonomy-worker/register_native_attempt",json=request,
            headers={"Authorization":"Bearer worker-only"})
    assert response.status_code==403
    assert service.calls==0


def test_engineering_publication_rpc_uses_existing_worker_launch_grant():
    app = FastAPI()
    service = Service()
    calls = []

    def authorize(attempt_id, repository, branch, base_commit, candidate_commit):
        calls.append((attempt_id, repository, branch, base_commit, candidate_commit))
        return {"admitted": True}

    service.authorize_engineering_publication = authorize
    grant = WorkerGrant("pilot", "worker-owner", frozenset({"project"}),
                        frozenset({"authorize_provider_launch"}))
    install_worker_routes(app, service=service, settings=None,
        grants={("pilot", "provider"): grant}, canonical_task_model=models.TaskInput,
        canonical_output_model=models.TaskOutput,
        binding_matcher=lambda _, token: SimpleNamespace(route="pilot", worker_id="provider")
        if token == "worker-only" else None)
    args = {"attempt_id": "attempt", "repository": "owner/repo", "branch": "main",
            "base_commit": "a" * 40, "candidate_commit": "b" * 40}
    path = "/autonomy-worker/authorize_engineering_publication"
    with TestClient(app) as client:
        for token in ("model-turn-capability", "worker-only"):
            response = client.post(path, json={"arguments": args},
                                   headers={"Authorization": f"Bearer {token}"})
            if token == "worker-only":
                assert response.json() == {"result": {"admitted": True}}
            else:
                assert response.status_code == 403
    assert calls == [tuple(args.values())]
    ungranted, _ = app_for()
    with TestClient(ungranted) as client:
        assert client.post(path, json={"arguments": args},
                           headers={"Authorization": "Bearer worker-only"}).status_code == 403


def test_worker_context_rpc_preserves_complete_native_replay_binding():
    app=FastAPI();service=Service()
    grant=WorkerGrant("pilot","worker-owner",frozenset({"project"}),frozenset({"load_turn_context"}))
    install_worker_routes(app,service=service,settings=None,
        grants={("pilot","provider"):grant},canonical_task_model=models.TaskInput,
        canonical_output_model=models.TaskOutput,
        binding_matcher=lambda settings,token:SimpleNamespace(route="pilot",worker_id="provider") if token=="worker-only" else None)
    value={**packet()["arguments"]["value"],"attempt_id":"attempt","activity_id":"native-activity",
          "coordinator_run_id":"native-coordinator"}
    with TestClient(app) as client:
        response=client.post('/autonomy-worker/load_turn_context',json={"arguments":{"value":value}},
                             headers={"Authorization":"Bearer worker-only"})
        legacy={key:item for key,item in value.items() if key not in {"activity_id","coordinator_run_id"}}
        legacy_response=client.post('/autonomy-worker/load_turn_context',
            json={"arguments":{"value":legacy}},headers={"Authorization":"Bearer worker-only"})
    assert response.status_code==200
    assert legacy_response.status_code==200
    assert service.context_calls==[value,legacy]


def test_worker_principal_is_not_request_controlled():
    app,service=app_for();data=packet();data["arguments"]["principal_id"]="owner"
    with TestClient(app) as client:
        assert client.post('/autonomy-worker/load_turn_task',json=data,headers={"Authorization":"Bearer worker-only"}).status_code==403
    assert service.calls==0


def test_worker_stop_poll_is_scoped_read_only_rpc():
    app=FastAPI();service=Service()
    grant=WorkerGrant("pilot","worker-owner",frozenset({"project"}),frozenset({"check_attempt_stop"}))
    install_worker_routes(app,service=service,settings=None,
        grants={("pilot","provider"):grant},canonical_task_model=models.TaskInput,
        canonical_output_model=models.TaskOutput,
        binding_matcher=lambda settings,token:SimpleNamespace(route="pilot",worker_id="provider") if token=="worker-only" else None)
    with TestClient(app) as client:
        response=client.post('/autonomy-worker/check_attempt_stop',json={"arguments":{"attempt_id":"attempt-1"}},
                             headers={"Authorization":"Bearer worker-only"})
        assert response.status_code==200
        assert response.json()["result"]["stop_requested"] is False
        denied=client.post('/autonomy-worker/check_attempt_stop',json={"arguments":{"attempt_id":"attempt-2"}},
                           headers={"Authorization":"Bearer model-turn-capability"})
        assert denied.status_code==403
    assert service.stop_calls==["attempt-1"]


def test_release_pin_read_is_worker_authenticated_and_run_scoped():
    app=FastAPI();service=Service();service.pin_calls=[]
    grant=WorkerGrant("pilot","worker-owner",frozenset({"project"}),frozenset({"get_release_pins"}))
    install_worker_routes(app,service=service,settings=None,
        grants={("pilot","provider"):grant},canonical_task_model=models.TaskInput,
        canonical_output_model=models.TaskOutput,
        binding_matcher=lambda settings,token:SimpleNamespace(route="pilot",worker_id="provider") if token=="worker-only" else None)
    with TestClient(app) as client:
        denied=client.post("/autonomy-worker/get_release_pins",json={"arguments":{"run_id":"run"}},
            headers={"Authorization":"Bearer model-turn-capability"})
        assert denied.status_code==403
        allowed=client.post("/autonomy-worker/get_release_pins",json={"arguments":{"run_id":"run"}},
            headers={"Authorization":"Bearer worker-only"})
        assert allowed.status_code==200
        assert allowed.json()["result"]=={"gateway_pin":"a"*40,"task_pin":"b"*40}
        extra=client.post("/autonomy-worker/get_release_pins",json={"arguments":{"run_id":"run","path":"/tmp/fake"}},
            headers={"Authorization":"Bearer worker-only"})
        assert extra.status_code==400
    assert service.pin_calls==["run"]

    app=FastAPI();service=Service();service.pin_calls=[]
    wrong_project=WorkerGrant("pilot","worker-owner",frozenset({"other-project"}),frozenset({"get_release_pins"}))
    install_worker_routes(app,service=service,settings=None,
        grants={("pilot","provider"):wrong_project},canonical_task_model=models.TaskInput,
        canonical_output_model=models.TaskOutput,
        binding_matcher=lambda settings,token:SimpleNamespace(route="pilot",worker_id="provider") if token=="worker-only" else None)
    with TestClient(app) as client:
        response=client.post("/autonomy-worker/get_release_pins",json={"arguments":{"run_id":"run"}},
            headers={"Authorization":"Bearer worker-only"})
        assert response.status_code==403
    assert service.pin_calls==[]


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


def test_stop_poll_uses_bounded_timeout_and_fails_closed_on_transport_error():
    seen=[]
    def lost(request):
        seen.append(request.extensions.get("timeout"))
        raise httpx.ReadTimeout("stop poll timeout")
    client=WorkerGatewayClient("https://127.0.0.1:30889","worker-only",
        canonical_task_model=models.TaskInput,transport=httpx.MockTransport(lost))
    try:
        with pytest.raises(GatewayError) as error:
            client.check_attempt_stop(attempt_id="attempt-1")
        assert error.value.code=="unavailable"
        assert len(seen)==1
        assert seen[0]["read"]==2
    finally:client.close()


def test_trusted_stage_artifact_read_is_scoped_and_unavailable_transport_is_not_replayed():
    app,_=app_for()
    with TestClient(app) as client:
        data={"arguments":{"attempt_id":"attempt"}}
        result=client.post('/autonomy-worker/collect_turn_artifacts',json=data,headers={"Authorization":"Bearer worker-only"})
        assert result.status_code==200 and result.json()['result'][0]['digest']=="a"*64
        assert client.post('/autonomy-worker/collect_turn_artifacts',json=data,headers={"Authorization":"Bearer model-turn-capability"}).status_code==403
    app,_=app_for("other-project")
    with TestClient(app) as client:
        assert client.post('/autonomy-worker/collect_turn_artifacts',json=data,headers={"Authorization":"Bearer worker-only"}).status_code==403


def test_commit_turn_cas_outcome_survives_worker_http_boundary():
    app=FastAPI()
    class CommitService(Service):
        def commit_turn(self, value, task, output, receipt_ref):
            return CommitTurnOutcome([], outcome={"status":"conflict","published":False},
                output_override={"task_id":task.task_id,"status":"partial",
                                 "summary":"checkpoint race","remaining_work":"retry"})
    service=CommitService()
    grant=WorkerGrant("pilot","worker-owner",frozenset({"project"}),frozenset({"commit_turn"}))
    install_worker_routes(app,service=service,settings=None,
        grants={("pilot","provider"):grant},canonical_task_model=models.TaskInput,
        canonical_output_model=models.TaskOutput,
        binding_matcher=lambda settings,token:SimpleNamespace(route="pilot",worker_id="provider") if token=="worker-only" else None)
    value=packet()["arguments"]["value"]
    task=models.TaskInput(task_id="task",objective="fixture",repository="repo",branch="main",
                          deliverable="fixture",acceptance_criteria=["fixture"])
    output=models.TaskOutput(task_id="task",status=models.TaskStatus.DONE,summary="original",
                             evidence=[models.Evidence(description="proof",reference="x",verified=True)])
    request={"arguments":{"value":value,"task":task.model_dump(mode="json"),
                           "output":output.model_dump(mode="json"),"receipt_ref":"a"*64}}
    with TestClient(app) as client:
        response=client.post('/autonomy-worker/commit_turn',json=request,
                             headers={"Authorization":"Bearer worker-only"})
    assert response.status_code==200
    result=response.json()["result"]
    assert result["children"]==[]
    assert result["outcome"]["status"]=="conflict"
    assert result["output_override"]["status"]=="partial"


def test_root_native_binding_rpc_is_explicitly_scoped_and_preserves_wire_shape():
    app=FastAPI(); service=Service()
    grant=WorkerGrant("pilot","worker-owner",frozenset({"project"}),frozenset({"bind_root_native"}))
    install_worker_routes(app,service=service,settings=None,
        grants={("pilot","provider"):grant},canonical_task_model=models.TaskInput,
        canonical_output_model=models.TaskOutput,
        binding_matcher=lambda settings,token:SimpleNamespace(route="pilot",worker_id="provider") if token=="worker-only" else None)
    with TestClient(app) as client:
        response=client.post('/autonomy-worker/bind_root_native',
            json={"arguments":{"run_id":"run","native_run_id":"native-root"}},
            headers={"Authorization":"Bearer worker-only"})
        assert response.status_code==200
        assert response.json()["result"]["native_run_id"]=="native-root"
        denied=client.post('/autonomy-worker/bind_root_native',
            json={"arguments":{"run_id":"run","native_run_id":"native-root","principal_id":"owner"}},
            headers={"Authorization":"Bearer worker-only"})
        assert denied.status_code==403
    assert service.binding_calls==[("run","native-root")]


def test_release_pin_client_calls_read_only_rpc():
    calls=[]
    def respond(request):
        calls.append(request)
        return httpx.Response(200,json={"result":{"gateway_pin":"a"*40,"task_pin":"b"*40}})
    client=WorkerGatewayClient("https://127.0.0.1:30889","worker-only",
        canonical_task_model=models.TaskInput,transport=httpx.MockTransport(respond))
    try:
        assert client.get_release_pins(run_id="run")=={"gateway_pin":"a"*40,"task_pin":"b"*40}
        assert calls[0].url.path=="/autonomy-worker/get_release_pins"
    finally:
        client.close()


def test_release_pin_read_timeout_is_classified_as_retryable_read_failure():
    def timeout(_request):
        raise httpx.ReadTimeout("fixture read timed out")
    client=WorkerGatewayClient("https://127.0.0.1:30889","worker-only",
        canonical_task_model=models.TaskInput,transport=httpx.MockTransport(timeout))
    try:
        with pytest.raises(GatewayError) as error:
            client.get_release_pins(run_id="run")
        assert error.value.code=="unavailable"
    finally:
        client.close()


def test_worker_rpc_preserves_specific_gateway_error_detail():
    app = FastAPI()
    class RejectingService(Service):
        def load_turn_task(self, value):
            raise GatewayError("forbidden", "attempt role mode does not match the approved project role")
    service = RejectingService()
    grant = WorkerGrant("pilot", "worker-owner", frozenset({"project"}), frozenset({"load_turn_task"}))
    install_worker_routes(app, service=service, settings=None,
        grants={("pilot", "provider"): grant}, canonical_task_model=models.TaskInput,
        canonical_output_model=models.TaskOutput,
        binding_matcher=lambda _, token: SimpleNamespace(route="pilot", worker_id="provider") if token == "worker-only" else None)
    with TestClient(app) as client:
        resp = client.post("/autonomy-worker/load_turn_task", json=packet(), headers={"Authorization": "Bearer worker-only"})
    assert resp.status_code == 403
    assert resp.json()["error"]["detail"] == "attempt role mode does not match the approved project role"

    def respond(_req):
        return httpx.Response(403, json={"error": {"code": "forbidden", "detail": "specific denial reason"}})
    wclient = WorkerGatewayClient("https://127.0.0.1:30889", "worker-only",
        canonical_task_model=models.TaskInput, transport=httpx.MockTransport(respond))
    try:
        with pytest.raises(GatewayError) as err:
            wclient.get_release_pins(run_id="run")
        assert err.value.code == "forbidden"
        assert err.value.detail == "specific denial reason"
    finally:
        wclient.close()
