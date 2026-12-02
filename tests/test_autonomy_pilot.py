from __future__ import annotations

from pathlib import Path
import os
import sys
import sysconfig

from profile_os.autonomy_pilot import _insert_source_path, bootstrap_canonical_project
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
