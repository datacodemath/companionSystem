"""Private no-provider disconnect/readback smoke, never an AT-TRACE run."""
from __future__ import annotations

import json
import os
import sys
import time
import uuid
from pathlib import Path

import httpx


BASE=os.environ.get("AUTONOMY_MCP_URL","https://127.0.0.1:30889/mcp")
PROJECT=os.environ["AUTONOMY_PILOT_PROJECT_ID"]
PROFILE=os.environ.get("AUTONOMY_FIXTURE_PERSONA","trace")
VERIFY=os.environ.get("AUTONOMY_PILOT_TLS_CA_FILE",True)
EVIDENCE_FILE=os.environ.get("AUTONOMY_SMOKE_EVIDENCE_FILE")


def rpc(client:httpx.Client,method:str,params:dict|None=None)->dict:
    response=client.post(BASE,json={"jsonrpc":"2.0","id":1,"method":method,
        **({"params":params} if params is not None else {})})
    response.raise_for_status()
    data=response.json()
    if "error" in data:
        raise RuntimeError(f"MCP {method} failed with RPC code {data['error'].get('code')}")
    return data["result"]


def call_tool(client:httpx.Client,name:str,arguments:dict)->dict:
    result=rpc(client,"tools/call",{"name":name,"arguments":arguments})
    if result.get("isError"):
        raise RuntimeError(f"MCP tool {name} returned an error")
    return result["structuredContent"]


def _write_private_json(path:Path,payload:dict,*,exclusive:bool)->None:
    path.parent.mkdir(parents=True,exist_ok=True)
    body=(json.dumps(payload,sort_keys=True,separators=(",",":"))+"\n").encode()
    if exclusive:
        descriptor=os.open(path,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600)
        try:
            with os.fdopen(descriptor,"wb") as stream:
                stream.write(body)
                stream.flush()
                os.fsync(stream.fileno())
        except BaseException:
            try: path.unlink()
            except OSError: pass
            raise
    else:
        temporary=path.with_name(path.name+"."+uuid.uuid4().hex+".tmp")
        descriptor=os.open(temporary,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600)
        try:
            with os.fdopen(descriptor,"wb") as stream:
                stream.write(body)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temporary,path)
            directory=os.open(path.parent,os.O_RDONLY)
            try: os.fsync(directory)
            finally: os.close(directory)
        finally:
            try: temporary.unlink()
            except FileNotFoundError: pass


def prepare_admission_evidence(*,request_key:str,project_id:str,persona:str,task:dict)->dict:
    """Persist the exact idempotent request before sending it to the gateway."""
    if not EVIDENCE_FILE:
        return {"request_key":request_key,"project_id":project_id,"persona":persona,
            "task":task,"state":"prepared","run_id":None}
    path=Path(EVIDENCE_FILE)
    if path.exists():
        existing=json.loads(path.read_text())
        if (not isinstance(existing,dict) or set(existing)!={"request_key","project_id","persona","task","state","run_id"}
                or existing["project_id"]!=project_id or existing["persona"]!=persona
                or not isinstance(existing["task"],dict)
                or {key:value for key,value in existing["task"].items() if key!="task_id"}
                    !={key:value for key,value in task.items() if key!="task_id"}
                or not isinstance(existing["request_key"],str) or not existing["request_key"].startswith("no-provider-")
                or existing["state"] not in {"prepared","submitted"}
                or (existing["state"]=="submitted" and not isinstance(existing["run_id"],str))
                or (existing["state"]=="prepared" and existing["run_id"] is not None)):
            raise RuntimeError("existing smoke admission evidence does not match this isolated fixture")
        return existing
    record={"request_key":request_key,"project_id":project_id,"persona":persona,
        "task":task,"state":"prepared","run_id":None}
    _write_private_json(path,record,exclusive=True)
    return record


def persist_submitted_run(record:dict,run_id:str)->dict:
    """Atomically bind the returned run ID without replacing another admission."""
    if not isinstance(run_id,str) or not run_id:
        raise RuntimeError("gateway returned no logical run ID")
    prior=record.get("run_id")
    if prior and prior!=run_id:
        raise RuntimeError("gateway idempotency replay returned a different run ID")
    bound={**record,"state":"submitted","run_id":run_id}
    if EVIDENCE_FILE:
        _write_private_json(Path(EVIDENCE_FILE),bound,exclusive=False)
    return bound


def main()->int:
    if os.environ.get("AUTONOMY_FIXTURE_ONLY")!="1":
        raise RuntimeError("set AUTONOMY_FIXTURE_ONLY=1 only for the isolated no-provider fixture route")
    required=("AUTONOMY_OPERATOR_TOKEN","AUTONOMY_OBSERVER_TOKEN","AUTONOMY_FIXTURE_REPOSITORY",
        "AUTONOMY_FIXTURE_BRANCH","AUTONOMY_FIXTURE_SHA")
    missing=[key for key in required if not os.environ.get(key)]
    if missing:
        raise RuntimeError("missing isolated fixture configuration: "+", ".join(missing))
    mandatory={"submit_task","spawn_subtask","get_run_status","list_runs","get_result","schedule_task","get_metrics"}
    with httpx.Client(verify=VERIFY,timeout=10,headers={"Authorization":"Bearer "+os.environ["AUTONOMY_OPERATOR_TOKEN"],
            "Accept":"application/json"}) as submitter:
        tools=rpc(submitter,"tools/list").get("tools",[])
        names={tool.get("name") for tool in tools}
        if not mandatory<=names:
            raise RuntimeError("initial tools/list page is missing mandatory autonomy tools")
        task_id="fixture-"+str(uuid.uuid4())
        request_key="no-provider-"+str(uuid.uuid4())
        task={"task_id":task_id,
            "objective":"Complete a deterministic no-provider connectivity fixture.",
            "repository":os.environ["AUTONOMY_FIXTURE_REPOSITORY"],
            "branch":os.environ["AUTONOMY_FIXTURE_BRANCH"],
            "base_commit":os.environ["AUTONOMY_FIXTURE_SHA"],
            "deliverable":"A short fixture receipt.","acceptance_criteria":["persist a canonical terminal result"]}
        admission=prepare_admission_evidence(request_key=request_key,project_id=PROJECT,
            persona=PROFILE,task=task)
        if admission["state"]=="prepared":
            submitted=call_tool(submitter,"submit_task",{"project_id":PROJECT,"persona":PROFILE,
                "request_key":admission["request_key"],"task":admission["task"]})
            admission=persist_submitted_run(admission,submitted["run_id"])
    run_id=admission["run_id"]
    deadline=time.monotonic()+120
    with httpx.Client(verify=VERIFY,timeout=10,headers={"Authorization":"Bearer "+os.environ["AUTONOMY_OBSERVER_TOKEN"],
            "Accept":"application/json"}) as observer:
        while time.monotonic()<deadline:
            result=call_tool(observer,"get_result",{"run_id":run_id})
            if result.get("state") in {"failed","blocked","uncertain","cancelled"}:
                failure=result.get("failure") or {}
                code=failure.get("code","no_terminal_output") if isinstance(failure,dict) else "no_terminal_output"
                raise RuntimeError(f"fixture reached {result['state']} without a verified TaskOutput ({code})")
            if result.get("task_output") is not None:
                output=result["task_output"]
                if output.get("status") not in {"done","partial","blocked","failed"} or not result.get("receipt_hash"):
                    raise RuntimeError("terminal fixture lacks a canonical output or receipt digest")
                print(json.dumps({"run_id":run_id,"state":output["status"],
                    "receipt_hash":result["receipt_hash"],"disconnect_readback":True},sort_keys=True))
                return 0
            time.sleep(min(2.0,max(0,result.get("retry_after_ms",1000)/1000)))
    raise TimeoutError("provider-free fixture did not produce a durable result within two minutes")


if __name__=="__main__":
    raise SystemExit(main())
