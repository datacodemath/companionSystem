from __future__ import annotations

from pathlib import Path
import os
import sys
import sysconfig
import pytest

from profile_os.autonomy_pilot import (
    _insert_source_path, bootstrap_canonical_project, seed_disposable_project,
)
from profile_os.projects import Projects
from profile_os.storage import Store


CATALOG=Path(__file__).resolve().parents[1]/"ops/autonomy-pilot/companions-public-catalog-20261202.json"
TASK_SYSTEM=Path(os.environ.get("AUTONOMY_EXECUTOR_SOURCE","/home/agent/work/task-system-autonomy-executor")).resolve()


def test_executor_import_path_cannot_shadow_standard_library_queue(monkeypatch):
    monkeypatch.setenv("AUTONOMY_EXECUTOR_SOURCE",str(TASK_SYSTEM))
    root=_insert_source_path()
    assert str(root) in sys.path
    assert sys.path.index(sysconfig.get_paths()["stdlib"]) < sys.path.index(str(root))


def test_canonical_isolated_project_uses_public_identity_only_and_exact_approved_membership(tmp_path):
    store=Store(tmp_path/"profile-os")
    projects=Projects(store)
    project=bootstrap_canonical_project(projects,CATALOG)
    assert project["name"]=="autonomy_at_trace_v1"
    assert project["status"]=="active"
    member_ids={item["profile_id"] for item in project["members"]}
    assert len(member_ids)==21 and "trace" in member_ids
    assert not member_ids & {"system_notifier","tool_probe"}
    records=projects.query("trace",project["id"])
    assert len(records)==1 and records[0]["created_by_profile_id"]=="trace"
    assert records[0]["data"]=={
        "brief":"Complete one new short two-voice audio-scene commission under the Autonomy V1 acceptance contract.",
        "objective":"Trace directs the original work; performer, editor and evaluator decisions remain independent and evidence-backed.",
        "state":"active"}
    for profile_id in member_ids:
        profile=store.get_profile(profile_id)
        assert profile["profile_kind"]=="companion"
        assert (store.profiles_dir/profile_id/"who_you_are.md").read_text()==""
        assert (store.profiles_dir/profile_id/"what_you_do.md").read_text()==""
    assert bootstrap_canonical_project(projects,CATALOG)["id"]==project["id"]
    store.close()


def test_generic_limo_project_is_idempotent_and_conflicts_fail_closed(tmp_path):
    store=Store(tmp_path/"profile-os")
    projects=Projects(store)
    kwargs={"project_name":"autonomy_limo_qualification_v1",
        "purpose":"Readonly live qualification for Limo workbench.","creator":"limo",
        "trusted_profile_modes":{"limo":"workbench"}}
    project=bootstrap_canonical_project(projects,CATALOG,**kwargs)
    assert project["created_by_profile_id"]=="limo"
    assert bootstrap_canonical_project(projects,CATALOG,**kwargs)["id"]==project["id"]
    assert len(projects.query("limo",project["id"]))==1
    with pytest.raises(RuntimeError,match="already assigned"):
        bootstrap_canonical_project(projects,CATALOG,**{**kwargs,"purpose":"changed"})
    with pytest.raises(RuntimeError,match="already assigned"):
        bootstrap_canonical_project(projects,CATALOG,**{**kwargs,"creator":"hilo"})
    store.close()


@pytest.mark.parametrize("kwargs", [
    {"creator":"outsider"},
    {"trusted_profile_modes":{"outsider":"workbench"}},
    {"trusted_profile_modes":{"limo":"forum"}},
    {"trusted_profile_modes":{"limo":"secondary"}},
])
def test_generic_project_rejects_outsider_or_illegal_trusted_modes(tmp_path, kwargs):
    store=Store(tmp_path/"profile-os")
    projects=Projects(store)
    with pytest.raises(ValueError):
        bootstrap_canonical_project(projects,CATALOG,
            project_name="autonomy_limo_rejection_v1",purpose="qualification",**kwargs)
    assert projects.db.execute("SELECT COUNT(*) FROM projects").fetchone()[0]==0
    store.close()


class _SeedConn:
    def __enter__(self): return self
    def __exit__(self,*args): return False
    class _Result:
        def fetchone(self): return None
    def execute(self,*args): return self._Result()


class _SeedService:
    def __init__(self): self.seeded=None; self.grants=[]
    def connect(self): return _SeedConn()
    def seed_project(self,*args,**kwargs): self.seeded=(args,kwargs)
    def grant_project(self,*args): self.grants.append(args)


def test_seed_route_override_is_validated_and_applied(tmp_path):
    store=Store(tmp_path/"profile-os")
    projects=Projects(store)
    project=bootstrap_canonical_project(projects,CATALOG,
        project_name="autonomy_limo_seed_v1",purpose="qualification",creator="limo",
        trusted_profile_modes={"limo":"workbench"})
    service=_SeedService()
    seed_disposable_project(service,project_id=project["id"],environment="pilot",
        admin_principal="admin",observer_principal="observer",model="model",
        reasoning_effort="medium",project_registry=projects,
        trusted_profile_modes={"limo":"workbench"})
    policy=service.seeded[1]["route_policy"]
    assert policy["profile_modes"]["limo"]=="workbench"
    with pytest.raises(ValueError,match="unsupported"):
        seed_disposable_project(service,project_id=project["id"],environment="pilot",
            admin_principal="admin",observer_principal="observer",model="model",
            reasoning_effort="medium",project_registry=projects,
            trusted_profile_modes={"limo":"forum"})
    store.close()
