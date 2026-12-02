"""Private no-provider disconnect/readback smoke, never an AT-TRACE run."""
from __future__ import annotations

import json
import os
import sys
import time
import uuid

import httpx


BASE=os.environ.get("AUTONOMY_MCP_URL","https://127.0.0.1:30889/mcp")
PROJECT=os.environ["AUTONOMY_PILOT_PROJECT_ID"]
PROFILE=os.environ.get("AUTONOMY_FIXTURE_PERSONA","trace")
VERIFY=os.environ.get("AUTONOMY_PILOT_TLS_CA_FILE",True)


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
        submitted=call_tool(submitter,"submit_task",{"project_id":PROJECT,"persona":PROFILE,
            "request_key":"no-provider-"+str(uuid.uuid4()),"task":{"task_id":task_id,
            "objective":"Complete a deterministic no-provider connectivity fixture.",
            "repository":os.environ["AUTONOMY_FIXTURE_REPOSITORY"],
            "branch":os.environ["AUTONOMY_FIXTURE_BRANCH"],
            "base_commit":os.environ["AUTONOMY_FIXTURE_SHA"],
            "deliverable":"A short fixture receipt.","acceptance_criteria":["persist a canonical terminal result"]}})
    run_id=submitted["run_id"]
    deadline=time.monotonic()+120
    with httpx.Client(verify=VERIFY,timeout=10,headers={"Authorization":"Bearer "+os.environ["AUTONOMY_OBSERVER_TOKEN"],
            "Accept":"application/json"}) as observer:
        while time.monotonic()<deadline:
            result=call_tool(observer,"get_result",{"run_id":run_id})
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
