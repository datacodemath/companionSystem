from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from uuid import uuid4

import pytest
pytest.importorskip("hatchet_sdk")

from pydantic import BaseModel

from profile_os.autonomy_mcp import GatewayError
from profile_os.autonomy_native_hatchet import (PinnedHatchetAdapter, SCHEDULE_ENTRY_WORKFLOW,
    ScheduleEntryInput, build_schedule_entry_worker, inspect_schedule_fire)


class Envelope(BaseModel):
    project_id: str
    task_id: str
    run_id: str
    root_run_id: str
    parent_run_id: str | None = None


def adapter():
    calls = []
    schedule = str(uuid4())
    class Triggers:
        def create(self, **kwargs):
            calls.append(kwargs)
            return SimpleNamespace(metadata=SimpleNamespace(id="engine-trigger"),
                                   trigger_at=kwargs["trigger_at"].replace(microsecond=0))
        def get(self, identifier):
            return SimpleNamespace(additional_metadata={"autonomy_schedule_id": schedule})
        def delete(self, identifier):
            calls.append(("delete", identifier))
    class Coordinator:
        def run(self, **kwargs):
            calls.append(kwargs)
            return SimpleNamespace(workflow_run_id="native-root")
    class Runs:
        def cancel(self, identifier):
            calls.append(("cancel", identifier))
    hatchet = SimpleNamespace(scheduled=Triggers(), cron=Triggers(), runs=Runs())
    return PinnedHatchetAdapter(hatchet, Coordinator(), Envelope,
        schedule_entry_name="entry"), calls, schedule


def test_root_is_async_admission_and_keeps_stable_native_key():
    api, calls, _ = adapter()
    root = str(uuid4())
    envelope = dict(project_id="project", task_id="task", run_id=root, root_run_id=root)
    assert api.start_root(logical_run_id=root, input_envelope=envelope,
                          idempotency_key="stable")["native_run_id"] == "native-root"
    assert calls[0]["wait_for_result"] is False
    assert calls[0]["options"].key == "stable"
    with pytest.raises(GatewayError):
        api.start_root(logical_run_id=root, input_envelope={**envelope, "objective": "private"},
                       idempotency_key="stable")


def test_schedule_filters_private_template_and_native_delete_checks_binding():
    api, calls, schedule = adapter()
    at = (datetime.now(timezone.utc) + timedelta(minutes=5)).isoformat().replace("+00:00", "Z")
    result = api.create_schedule(schedule_id=schedule, payload={"when": {"at": at},
        "task": {"objective": "private manuscript"}}, idempotency_key="stable")
    assert result["native_trigger_id"] == "once:engine-trigger"
    assert calls[0]["input"] == {"schedule_id": schedule}
    assert "private" not in repr(calls)
    api.disable_schedule(schedule_id=schedule, native_trigger_id=result["native_trigger_id"],
                         idempotency_key="disable")
    assert calls[-1] == ("delete", "engine-trigger")
    with pytest.raises(GatewayError):
        api.disable_schedule(schedule_id=str(uuid4()), native_trigger_id="once:engine-trigger",
                             idempotency_key="spoof")


@pytest.mark.parametrize("activity_status,expected_applied",[("CANCELLED",True),("QUEUED",False)])
def test_cancel_ack_cannot_assert_descendant_cleanup(monkeypatch,tmp_path,activity_status,expected_applied):
    api, calls, _ = adapter()
    import grpc
    from hatchet_sdk.contracts.v1 import workflows_pb2_grpc
    native_run=str(uuid4()); child_run=str(uuid4()); activity=str(uuid4())
    ca=tmp_path/"hatchet-ca.pem"
    ca.write_bytes(b"fixture CA")
    calls=[]
    class Stub:
        def __init__(self,channel): calls.append(("stub",channel))
        def CancelTasks(self,request,*,metadata,timeout):
            calls.append(("cancel",list(request.external_ids),metadata,timeout))
            return SimpleNamespace(cancelled_tasks=[native_run,child_run,activity])
    class Channel:
        def close(self): calls.append(("closed",))
    channel=Channel()
    monkeypatch.setattr(grpc,"secure_channel",lambda target,credentials,options:(
        calls.append(("channel",target,options)) or channel))
    monkeypatch.setattr(workflows_pb2_grpc,"AdminServiceStub",Stub)
    api.hatchet._client=SimpleNamespace(config=SimpleNamespace(token="fixture-scoped-token",
        host_port="127.0.0.1:27077",tls_config=SimpleNamespace(strategy="tls",
            root_ca_file=str(ca),server_name="127.0.0.1")))
    status_ids=[]
    class Runs:
        def get_status(self,identity):
            status_ids.append(identity)
            return SimpleNamespace(value=activity_status if identity==activity else "CANCELLED")
    api.hatchet.runs=Runs()
    cleanup=[]
    api.cleanup_verifier=lambda run_id:cleanup.append(run_id) or False
    result = api.cancel_subtree(run_id=str(uuid4()), native_run_id=native_run,
        native_run_ids=[child_run],activity_ids=[activity],idempotency_key="c")
    assert result == {"applied": expected_applied, "cleanup_proven": False}
    assert calls[0]==("channel","127.0.0.1:27077",(("grpc.ssl_target_name_override","127.0.0.1"),))
    assert calls[2]==("cancel",[native_run,child_run,activity],(("authorization","Bearer fixture-scoped-token"),),12)
    assert calls[-1]==("closed",)
    assert bool(cleanup)==expected_applied
    assert status_ids==[native_run,child_run,activity]


def test_cancel_reconciliation_only_reads_native_state_and_checks_cleanup():
    api, calls, _ = adapter()
    root = str(uuid4()); native = str(uuid4()); activity = str(uuid4())
    states = {native: 'CANCELLED', activity: 'RUNNING'}
    reads = []
    api.hatchet.runs = SimpleNamespace(get_status=lambda identity: reads.append(identity) or states[identity])
    checked = []
    api.cleanup_verifier = lambda run_id: checked.append(run_id) or True
    result = api.inspect_subtree_cancellation(run_id=root, native_run_id=native, activity_ids=[activity])
    assert result == {'applied': False, 'cleanup_proven': False} and not checked
    states[activity] = 'CANCELLED'
    result = api.inspect_subtree_cancellation(run_id=root, native_run_id=native, activity_ids=[activity])
    assert result == {'applied': True, 'cleanup_proven': True}
    assert checked == [root] and reads == [native, activity, native, activity]
    assert calls == []  # No cancel/create/replay operation exists in this path.


def test_native_failure_reconciliation_requires_exact_logical_binding_and_hides_engine_diagnostic():
    logical=str(uuid4()); native_id="native-failed"
    native=SimpleNamespace(metadata=SimpleNamespace(id=native_id),
        input={"input":{"run_id":logical,"root_run_id":logical},"parents":{},
            "triggers":{"filter_payload":None}},status=SimpleNamespace(value="FAILED"),
        started_at=None,finished_at=None,error_message="sensitive engine diagnostic")
    class Runs:
        def get(self,run_id): return SimpleNamespace(run=native)
    api,_,_=adapter(); api.hatchet.runs=Runs()
    failure=api.inspect_prestart_failure(logical_run_id=logical,native_run_id=native_id)
    assert failure["state"]=="failed"
    assert failure["failure"]=={"phase":"native_execution","code":"native_workflow_failed",
        "detail":"The native workflow failed before a verified logical result was stored."}
    assert "sensitive engine diagnostic" not in repr(failure)
    native.input={"input":{"run_id":logical,"root_run_id":logical},"parents":[],
        "triggers":{"filter_payload":None}}
    with pytest.raises(GatewayError,match="stored logical root binding"):
        api.inspect_prestart_failure(logical_run_id=logical,native_run_id=native_id)
    native.input={"run_id":logical,"root_run_id":logical}  # legacy fixture input remains accepted
    assert api.inspect_prestart_failure(logical_run_id=logical,native_run_id=native_id)["state"]=="failed"
    native.input={"run_id":str(uuid4()),"root_run_id":str(uuid4())}
    with pytest.raises(GatewayError,match="stored logical root binding"):
        api.inspect_prestart_failure(logical_run_id=logical,native_run_id=native_id)


def test_root_binding_proof_reads_exact_native_id_coordinator_shape_and_project():
    api, _, _ = adapter()
    logical = str(uuid4()); native_id = "native-root"
    native = SimpleNamespace(
        metadata=SimpleNamespace(id=native_id, workflow_name="autonomy-coordinator-v1"),
        input={"input":{"project_id":"project","task_id":"task","run_id":logical,
            "root_run_id":logical,"parent_run_id":None},"parents":{},"triggers":{}},
    )
    class Runs:
        def get(self, identity):
            assert identity == native_id
            return SimpleNamespace(run=native)
    api.hatchet.runs = Runs()
    proof = api.verify_root_native_identity(logical_run_id=logical, native_run_id=native_id)
    assert proof["project_id"] == "project" and proof["root_run_id"] == logical
    native.input["input"].pop("parent_run_id")
    with pytest.raises(GatewayError, match="coordinator root envelope"):
        api.verify_root_native_identity(logical_run_id=logical, native_run_id=native_id)
    native.input["input"]["parent_run_id"] = None
    native.metadata.workflow_name = "autonomy-activity-v1"
    with pytest.raises(GatewayError, match="coordinator workflow"):
        api.verify_root_native_identity(logical_run_id=logical, native_run_id=native_id)


def test_schedule_entry_uses_only_exact_native_fire_record():
    schedule=str(uuid4()); native_run="native-scheduled-run"
    additional={"autonomy_schedule_id":schedule,"autonomy_command_id":"create-command"}
    fired_at="2030-01-02T03:04:05Z"
    run=SimpleNamespace(metadata=SimpleNamespace(id=native_run),
        input={"input":{"schedule_id":schedule},"parents":{},"triggers":{"filter_payload":None}},additional_metadata=additional,
        created_at="2030-01-02T03:04:05Z")
    class Runs:
        def __init__(self):self.requested=[]
        def get(self,run_id):
            self.requested.append(run_id)
            return SimpleNamespace(run=run)
    runs=Runs()
    context=SimpleNamespace(workflow_run_id=native_run,additional_metadata=additional)
    service=SimpleNamespace(schedule_fire_binding=lambda schedule_id:
        {"native_trigger_id":"once:engine-trigger","next_fire_at":fired_at,
         "when_spec":{"at":fired_at},"enabled":True})
    occurrence=inspect_schedule_fire(ScheduleEntryInput(schedule_id=schedule),context,runs,service)
    assert occurrence.isoformat()=="2030-01-02T03:04:05+00:00"
    assert runs.requested==[native_run]
    with pytest.raises(GatewayError,match="confirmed native schedule binding"):
        inspect_schedule_fire(ScheduleEntryInput(schedule_id=schedule),context,runs)
    with pytest.raises(GatewayError,match="fire history"):
        inspect_schedule_fire(ScheduleEntryInput(schedule_id=schedule),
            SimpleNamespace(**{**vars(context),"workflow_run_id":"different-run"}),runs)


@pytest.mark.parametrize('native_parent', [None, ''])
def test_prerequisite_failure_reads_completed_bound_coordinator_only(native_parent):
    api, _, _ = adapter()
    root, child, native_id = str(uuid4()), str(uuid4()), 'native-join'
    native = SimpleNamespace(metadata=SimpleNamespace(id=native_id, workflow_name='autonomy-coordinator-v1'),
        input={'run_id': root, 'root_run_id': root, 'project_id': 'garden', 'task_id': 'root', 'parent_run_id': None},
        status=SimpleNamespace(value='COMPLETED'), finished_at=None,
        output={'status': 'blocked', 'failure_code': 'prerequisite_failed:' + child,
                'receipt_ref': 'e'*64, 'native_run_id': native_id, 'native_parent_run_id': native_parent})
    api.hatchet.runs = SimpleNamespace(get=lambda _: SimpleNamespace(run=native))
    proof = api.inspect_prerequisite_failure(logical_run_id=root, native_run_id=native_id)
    assert proof['child_run_id'] == child and proof['receipt_ref'] == 'e'*64
    assert proof['native_parent_run_id'] == (None if native_parent == '' else native_parent)
    direct = native.output
    native.output = {'coordinate': direct}
    assert api.inspect_prerequisite_failure(logical_run_id=root, native_run_id=native_id) == proof
    native.output = direct
    native.status.value = 'FAILED'
    assert api.inspect_prerequisite_failure(logical_run_id=root, native_run_id=native_id)['native_join_failed']
    native.status.value = 'RUNNING'
    assert api.inspect_prerequisite_failure(logical_run_id=root, native_run_id=native_id) is None
    native.status.value = 'COMPLETED'
    for key, bad in [('native_run_id', 'wrong'), ('receipt_ref', 'arbitrary'), ('failure_code', 'prerequisite_failed:invalid')]:
        saved = native.output[key]; native.output[key] = bad
        with pytest.raises(GatewayError):
            api.inspect_prerequisite_failure(logical_run_id=root, native_run_id=native_id)
        native.output[key] = saved
    native.output['native_parent_run_id'] = 'unexpected-root-parent'
    with pytest.raises(GatewayError, match='unexpected parent'):
        api.inspect_prerequisite_failure(logical_run_id=root, native_run_id=native_id)


@pytest.mark.parametrize('workflow', [None, 'autonomy-agent-turn-v1', 'resolved'])
def test_prerequisite_failure_requires_independent_workflow_identity(workflow):
    api, _, _ = adapter()
    root, child = str(uuid4()), str(uuid4())
    native = SimpleNamespace(metadata=SimpleNamespace(id='native', workflow_name=workflow if workflow != 'resolved' else None),
        workflow_id='resolved-workflow' if workflow == 'resolved' else None,
        status='COMPLETED', input={'run_id': root, 'root_run_id': root, 'project_id': 'garden',
            'task_id': 'root', 'parent_run_id': None},
        output={'status': 'blocked', 'failure_code': 'prerequisite_failed:'+child,
            'receipt_ref': 'e'*64, 'native_run_id': 'native', 'native_parent_run_id': None})
    api.hatchet.runs = SimpleNamespace(get=lambda _: SimpleNamespace(run=native))
    api.hatchet.workflows = SimpleNamespace(get=lambda _: SimpleNamespace(name='autonomy-coordinator-v1'))
    if workflow == 'resolved':
        assert api.inspect_prerequisite_failure(logical_run_id=root, native_run_id='native')['child_run_id'] == child
    else:
        with pytest.raises(GatewayError, match='identity missing|registered coordinator'):
            api.inspect_prerequisite_failure(logical_run_id=root, native_run_id='native')


@pytest.mark.parametrize('defect', [None, 'wrong_edge', 'parent_lookup', 'missing_parent'])
def test_nested_prerequisite_requires_exact_native_parent_and_sanitizes_lookup(defect):
    api, _, _ = adapter()
    root, child, failed = (str(uuid4()) for _ in range(3))
    native = SimpleNamespace(metadata=SimpleNamespace(id='child', workflow_name='autonomy-coordinator-v1'),
        status='COMPLETED', input={'project_id':'garden', 'task_id':'child-task', 'run_id':child,
            'root_run_id':root, 'parent_run_id':root}, parent_task_external_id='',
        additional_metadata={'hatchet__parent_workflow_run_id':'parent'},
        output={'status':'blocked', 'failure_code':'prerequisite_failed:'+failed, 'receipt_ref':'e'*64,
            'native_run_id':'child', 'native_parent_run_id':None if defect == 'missing_parent' else 'parent'})
    parent = SimpleNamespace(metadata=SimpleNamespace(id='parent', workflow_name='autonomy-coordinator-v1'),
        input={'project_id':'garden', 'task_id':'root-task', 'run_id':root,'root_run_id':root,'parent_run_id':None})
    def get(run):
        if run == 'child':
            return SimpleNamespace(run=native, tasks=[SimpleNamespace(workflow_run_external_id='child',
                parent_task_external_id='wrong' if defect == 'wrong_edge' else 'parent-task')])
        if defect == 'parent_lookup':
            raise RuntimeError('sensitive provider observation detail')
        return SimpleNamespace(run=parent, tasks=[SimpleNamespace(task_external_id='parent-task', workflow_run_external_id='parent')])
    api.hatchet.runs = SimpleNamespace(get=get)
    if defect:
        with pytest.raises(GatewayError) as error:
            api.inspect_prerequisite_failure(logical_run_id=child, native_run_id='child')
        assert 'sensitive' not in str(error.value)
        assert error.value.code == ('unavailable' if defect == 'parent_lookup' else 'conflict')
    else:
        assert api.inspect_prerequisite_failure(logical_run_id=child, native_run_id='child')['native_parent_run_id'] == 'parent'


def test_child_binding_checks_native_workflow_envelope_and_parent_task_edge():
    api, _, _ = adapter()
    root, child, native_id, parent_id, parent_task = (str(uuid4()) for _ in range(5))
    payload = dict(project_id='project', task_id='child', run_id=child, root_run_id=root, parent_run_id=root)
    native = SimpleNamespace(metadata=SimpleNamespace(id=native_id), workflow_id='workflow-id',
        parent_task_external_id=parent_task, input=payload, additional_metadata={'hatchet__parent_workflow_run_id': parent_id})
    parent = SimpleNamespace(metadata=SimpleNamespace(id=parent_id), workflow_id='parent-workflow', input={**payload, 'run_id': root, 'task_id': 'root', 'parent_run_id': None})
    api.hatchet.runs = SimpleNamespace(get=lambda rid: SimpleNamespace(run=native, tasks=[SimpleNamespace(workflow_run_external_id=native_id, parent_task_external_id=parent_task)]) if rid == native_id else
        SimpleNamespace(run=parent, tasks=[SimpleNamespace(task_external_id=parent_task, workflow_run_external_id=parent_id)]))
    api.hatchet.workflows = SimpleNamespace(get=lambda _: SimpleNamespace(name='autonomy-coordinator-v1'))
    proof = api.verify_child_native_identity(logical_run_id=child, native_run_id=native_id, native_parent_run_id=parent_id)
    assert proof == payload
    native.parent_task_external_id = str(uuid4())
    with pytest.raises(GatewayError, match='exact parent'):
        api.verify_child_native_identity(logical_run_id=child, native_run_id=native_id, native_parent_run_id=parent_id)
    native.parent_task_external_id = parent_task
    native.workflow_id = None
    with pytest.raises(GatewayError, match='identity missing'):
        api.verify_child_native_identity(logical_run_id=child, native_run_id=native_id, native_parent_run_id=parent_id)


@pytest.mark.parametrize('defect', [None, 'parent_workflow', 'parent_task_owner', 'contradictory_edges', 'child_edge', 'reserved_parent', 'invalid_envelope'])
def test_child_proof_checks_parent_workflow_and_real_sdk_null_run_edge(defect):
    api, _, _ = adapter()
    root, child, native_id, parent_id, parent_task = (str(uuid4()) for _ in range(5))
    payload = dict(project_id='project', task_id='child', run_id=child, root_run_id=root, parent_run_id=root)
    native = SimpleNamespace(metadata=SimpleNamespace(id=native_id), workflow_id='child-workflow',
        parent_task_external_id=None, input=payload, additional_metadata={'hatchet__parent_workflow_run_id': parent_id})
    parent = SimpleNamespace(metadata=SimpleNamespace(id=parent_id), workflow_id='parent-workflow',
        input={**payload, 'run_id': root, 'task_id': 'root', 'parent_run_id': None})
    child_task = SimpleNamespace(workflow_run_external_id=native_id, parent_task_external_id=parent_task)
    parent_task_row = SimpleNamespace(task_external_id=parent_task, workflow_run_external_id=parent_id)
    parent_details = SimpleNamespace(run=parent, tasks=[parent_task_row])
    if defect == 'parent_task_owner': parent_task_row.workflow_run_external_id = 'wrong-parent-owner'
    if defect == 'contradictory_edges':
        other = str(uuid4()); native.parent_task_external_id = other
        parent_details.tasks.append(SimpleNamespace(task_external_id=other, workflow_run_external_id=parent_id))
    if defect == 'child_edge': child_task.parent_task_external_id = str(uuid4())
    if defect == 'reserved_parent': native.additional_metadata['hatchet__parent_workflow_run_id'] = str(uuid4())
    if defect == 'invalid_envelope': parent.input['task_id'] = {'sensitive': 'never expose native validation input'}
    api.hatchet.runs = SimpleNamespace(get=lambda rid: SimpleNamespace(run=native, tasks=[child_task]) if rid == native_id else parent_details)
    api.hatchet.workflows = SimpleNamespace(get=lambda wid: SimpleNamespace(name='wrong-workflow' if defect == 'parent_workflow' and wid == 'parent-workflow' else 'autonomy-coordinator-v1'))
    if defect:
        with pytest.raises(GatewayError) as rejected:
            api.verify_child_native_identity(logical_run_id=child, native_run_id=native_id, native_parent_run_id=parent_id)
        assert rejected.value.code == 'conflict' and 'sensitive' not in str(rejected.value)
    else:
        assert api.verify_child_native_identity(logical_run_id=child, native_run_id=native_id, native_parent_run_id=parent_id) == payload


def test_build_schedule_entry_worker_real_sdk_146_construction():
    """Verify schedule-entry workflow/worker construction against pinned hatchet-sdk==1.46.0."""
    import base64
    import json
    import time
    from importlib.metadata import version

    from hatchet_sdk import ClientConfig, Hatchet
    from hatchet_sdk.config import ClientTLSConfig
    from hatchet_sdk.runnables.workflow import Workflow
    from hatchet_sdk.worker.worker import Worker

    assert version("hatchet-sdk") == "1.46.0"

    def _b64(obj: dict) -> str:
        return base64.urlsafe_b64encode(json.dumps(obj).encode()).rstrip(b"=").decode()

    header = _b64({"alg": "HS256", "typ": "JWT"})
    payload = _b64({
        "sub": "00000000-0000-4000-8000-000000000001",
        "exp": int(time.time()) + 3600,
        "grpc_broadcast_address": "127.0.0.1:27077",
        "server_url": "https://127.0.0.1:28889",
    })
    token = f"{header}.{payload}.signature"
    hatchet = Hatchet(config=ClientConfig(
        token=token,
        host_port="127.0.0.1:27077",
        server_url="https://127.0.0.1:28889",
        tls_config=ClientTLSConfig(strategy="none"),
    ))
    admitted = []
    service = SimpleNamespace(
        schedule_fire_binding=lambda schedule_id: None,
        admit_scheduled_occurrence=lambda schedule_id, occ: admitted.append((schedule_id, occ)) or {"admitted": True},
    )

    workflow, worker = build_schedule_entry_worker(hatchet, service)

    assert isinstance(workflow, Workflow)
    assert workflow.name == SCHEDULE_ENTRY_WORKFLOW
    valid_schedule_id = str(uuid4())
    parsed = workflow.input_validator.validate_python({"schedule_id": valid_schedule_id})
    assert isinstance(parsed, ScheduleEntryInput)
    assert parsed.schedule_id == valid_schedule_id
    with pytest.raises(Exception):
        workflow.input_validator.validate_python({"schedule_id": valid_schedule_id, "extra": "denied"})
    assert len(workflow.tasks) == 1
    task = workflow.tasks[0]
    assert task.name == "admit-scheduled-occurrence"
    assert task.retries == 0
    assert task.execution_timeout == timedelta(seconds=30)
    proto = workflow.to_proto()
    assert proto.name == SCHEDULE_ENTRY_WORKFLOW
    assert [t.readable_id for t in proto.tasks] == ["admit-scheduled-occurrence"]

    assert isinstance(worker, Worker)
    assert worker.name == "autonomy-schedule-control"
    assert worker.slot_config.get("default") == 1
    assert worker.slot_config.get("durable") == 0
    assert proto.tasks[0].action == f"{SCHEDULE_ENTRY_WORKFLOW}:admit-scheduled-occurrence"


def test_schedule_entry_handles_olap_zero_time_but_rejects_predated_fire():
    schedule = str(uuid4())
    native_run = "native-olap-run"
    additional = {"autonomy_schedule_id": schedule, "autonomy_command_id": "create-command"}
    fired_at = "2030-01-02T03:04:05Z"
    zero_time = datetime(1, 1, 1, tzinfo=timezone.utc)
    meta_created = datetime(2030, 1, 2, 3, 4, 5, 12000, tzinfo=timezone.utc)
    run = SimpleNamespace(
        metadata=SimpleNamespace(id=native_run, created_at=meta_created),
        input={"input": {"schedule_id": schedule}, "parents": {}, "triggers": {"filter_payload": None}},
        additional_metadata=additional,
        created_at=zero_time,
    )
    runs = SimpleNamespace(get=lambda rid: SimpleNamespace(run=run))
    context = SimpleNamespace(workflow_run_id=native_run, additional_metadata=additional)
    service = SimpleNamespace(schedule_fire_binding=lambda sid: {
        "native_trigger_id": "once:engine-trigger", "next_fire_at": fired_at,
        "when_spec": {"at": fired_at}, "enabled": True})
    # Go zero time on run.created_at falls back to run.metadata.created_at
    occurrence = inspect_schedule_fire(ScheduleEntryInput(schedule_id=schedule), context, runs, service)
    assert occurrence.isoformat() == "2030-01-02T03:04:05+00:00"
    # Genuine pre-dated timestamp still fails closed immediately
    run.created_at = datetime(2030, 1, 2, 3, 4, 4, 999000, tzinfo=timezone.utc)
    with pytest.raises(GatewayError, match="predates its confirmed engine fire"):
        inspect_schedule_fire(ScheduleEntryInput(schedule_id=schedule), context, runs, service)

