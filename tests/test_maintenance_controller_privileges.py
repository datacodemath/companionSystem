"""Owner bootstrap and the real maintenance CLI with a dedicated PostgreSQL login."""

from pathlib import Path

import psycopg
import pytest

from test_disaster_recovery_restore import isolated_pg_cluster
from test_disaster_recovery_transitions import recovery_runtime


GRANTS = (Path(__file__).resolve().parents[1] /
          "ops/autonomy-source/cutover/controller-grants.sql").read_text()


def test_controller_is_separate_from_runtime_and_owner(recovery_runtime):
    cluster, _, _, env, _, cli = recovery_runtime
    with psycopg.connect(cluster["owner_dsn"], autocommit=True) as owner:
        owner.execute("CREATE ROLE autonomy_controller LOGIN")
        owner.execute("GRANT autonomy_app TO autonomy_controller")
        with pytest.raises(psycopg.errors.RaiseException, match="unprivileged controller"):
            owner.execute(GRANTS)
        owner.execute("ROLLBACK")
        owner.execute("REVOKE autonomy_app FROM autonomy_controller")
        owner.execute(GRANTS)
        owner.execute(GRANTS)

    controller = cluster["owner_dsn"].replace("autonomy_owner@", "autonomy_controller@")
    with psycopg.connect(controller, autocommit=True) as conn:
        assert conn.execute("SELECT current_user").fetchone() == ("autonomy_controller",)
        for statement in (
            "SELECT task_id FROM autonomy_runs",
            "SELECT * FROM autonomy_tasks",
            "UPDATE autonomy_runs SET state='succeeded'",
            "UPDATE autonomy_maintenance SET singleton=true",
            "DELETE FROM autonomy_maintenance",
            "TRUNCATE autonomy_maintenance",
            "CREATE TABLE public.unexpected (id int)",
            "SET ROLE autonomy_owner",
            "SET ROLE autonomy_app",
        ):
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                conn.execute(statement)

    with psycopg.connect(cluster["app_dsn"], autocommit=True) as app:
        for statement in ("SET ROLE autonomy_controller",
                          "UPDATE autonomy_maintenance SET admission_open=true"):
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                app.execute(statement)

    env["AUTONOMY_MAINTENANCE_DB_URL"] = controller
    generation = cli("close")["generation"]
    assert cli("drain")["idle"]
    assert cli("assert_sealed")["idle"]
    assert cli("open", generation)["admission_open"]
