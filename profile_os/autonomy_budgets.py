"""Transactional V1 execution ceilings, not future provider reservations.

Use the application's existing transaction and dict-row connection. Call at
actual dispatch while holding the shared execution lock. A prior live/unknown
claim must be reconciled, never interpreted as permission to launch again.
"""
import re

from .autonomy_mcp import GatewayError

SCHEMA = """
CREATE TABLE IF NOT EXISTS autonomy_root_budgets (
 root_run_id uuid PRIMARY KEY REFERENCES autonomy_runs(run_id),
 deadline_at timestamptz NOT NULL, turns_used integer NOT NULL DEFAULT 0 CHECK(turns_used BETWEEN 0 AND 64)
);
CREATE TABLE IF NOT EXISTS autonomy_turn_admissions (
 run_id uuid NOT NULL REFERENCES autonomy_runs(run_id), turn integer NOT NULL CHECK(turn BETWEEN 0 AND 63),
 root_run_id uuid NOT NULL REFERENCES autonomy_root_budgets(root_run_id),
 attempt_id uuid NOT NULL UNIQUE, state text NOT NULL CHECK(state IN ('admitted','launched','unknown','not_started_failed','complete')),
 turn_counted boolean NOT NULL DEFAULT false, provider_observed boolean NOT NULL DEFAULT false,
 receipt_hash text, PRIMARY KEY(run_id,turn)
);
ALTER TABLE autonomy_turn_admissions ADD COLUMN IF NOT EXISTS turn_counted boolean NOT NULL DEFAULT false;
ALTER TABLE autonomy_turn_admissions ADD COLUMN IF NOT EXISTS provider_observed boolean NOT NULL DEFAULT false;
ALTER TABLE autonomy_root_budgets ADD COLUMN IF NOT EXISTS commission jsonb;
ALTER TABLE autonomy_root_budgets ADD COLUMN IF NOT EXISTS max_tasks integer NOT NULL DEFAULT 32 CHECK(max_tasks BETWEEN 1 AND 32);
ALTER TABLE autonomy_root_budgets ADD COLUMN IF NOT EXISTS max_provider_turns integer NOT NULL DEFAULT 64 CHECK(max_provider_turns BETWEEN 1 AND 64);
CREATE TABLE IF NOT EXISTS autonomy_engineering_publication_admissions (
 attempt_id uuid PRIMARY KEY REFERENCES autonomy_attempts(attempt_id),
 repository text NOT NULL, branch text NOT NULL, base_commit text NOT NULL,
 candidate_commit text NOT NULL, admitted_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE IF NOT EXISTS autonomy_infra_failures (
 attempt_id uuid PRIMARY KEY, run_id uuid NOT NULL REFERENCES autonomy_runs(run_id),
 created_at timestamptz NOT NULL DEFAULT now()
);
"""


class RootBudgetGuard:
    @staticmethod
    def bootstrap(conn):
        for statement in SCHEMA.split(";"):
            if statement.strip():
                conn.execute(statement)

    @staticmethod
    def register_root(conn, root_run_id):
        conn.execute("INSERT INTO autonomy_root_budgets(root_run_id,deadline_at) "
            "SELECT run_id,accepted_at+interval '120 minutes' FROM autonomy_runs "
            "WHERE run_id=%s AND root_run_id=run_id AND parent_run_id IS NULL "
            "ON CONFLICT(root_run_id) DO NOTHING", (root_run_id,))

    @classmethod
    def lock_root(cls, conn, run_id):
        """Lock budget → root run → target run, even for expired/cancelled runs.

        Cancellation and receipt reconciliation use this without admitting new
        execution. Every writer touching a root must use this lock order.
        """
        relation = conn.execute("SELECT root_run_id FROM autonomy_runs WHERE run_id=%s", (run_id,)).fetchone()
        if not relation:
            raise GatewayError("not_found", "run not found")
        root = str(relation["root_run_id"])
        cls.register_root(conn, root)
        budget = conn.execute("SELECT root_run_id,turns_used,deadline_at,commission,max_tasks,max_provider_turns,"
            "floor(extract(epoch from deadline_at-now()))::integer AS remaining_seconds "
            "FROM autonomy_root_budgets WHERE root_run_id=%s FOR UPDATE", (root,)).fetchone()
        if not budget:
            raise GatewayError("invalid_input", "invalid root budget binding")
        root_run = conn.execute("SELECT state,admission_closed FROM autonomy_runs WHERE run_id=%s FOR UPDATE", (root,)).fetchone()
        run = (root_run if str(run_id) == root else conn.execute(
            "SELECT state,admission_closed FROM autonomy_runs WHERE run_id=%s FOR UPDATE", (run_id,)).fetchone())
        budget = dict(budget)
        budget.update(root_state=root_run["state"], root_admission_closed=root_run["admission_closed"])
        return root, budget, run

    @classmethod
    def _lock(cls, conn, run_id):
        root, budget, run = cls.lock_root(conn, run_id)
        active = {"accepted", "queued", "running", "waiting"}
        if (run["admission_closed"] or budget["root_admission_closed"]
                or run["state"] not in active or budget["root_state"] not in active):
            raise GatewayError("conflict", "run is fenced for further execution")
        if budget["remaining_seconds"] <= 0:
            raise GatewayError("budget_exhausted", "root wall-time ceiling reached")
        return root, budget

    @classmethod
    def check_child_admission(cls, conn, parent_run_id, child_count=1):
        if type(child_count) is not int or child_count < 1:
            raise GatewayError("invalid_input", "invalid child count")
        root, budget = cls._lock(conn, parent_run_id)
        count = conn.execute("SELECT count(*) AS n FROM autonomy_runs WHERE root_run_id=%s", (root,)).fetchone()["n"]
        if count + child_count > budget["max_tasks"]:
            raise GatewayError("budget_exhausted", "root task ceiling reached")
        return budget["remaining_seconds"]

    @classmethod
    def admit_turn(cls, conn, run_id, turn, attempt_id):
        if type(turn) is not int or not 0 <= turn < 64:
            raise GatewayError("invalid_input", "invalid turn number")
        root, budget = cls._lock(conn, run_id)
        prior = conn.execute("SELECT attempt_id,state,receipt_hash FROM autonomy_turn_admissions "
                            "WHERE run_id=%s AND turn=%s FOR UPDATE", (run_id, turn)).fetchone()
        if prior and (str(prior["attempt_id"]) == str(attempt_id) or prior["state"] != "not_started_failed"):
            return {"new": False, "state": prior["state"], "attempt_id": str(prior["attempt_id"]),
                    "receipt_hash": prior["receipt_hash"], "remaining_seconds": budget["remaining_seconds"],
                    "deadline_at":budget["deadline_at"].isoformat()}
        failed = conn.execute("SELECT count(*) AS n FROM autonomy_infra_failures WHERE run_id=%s", (run_id,)).fetchone()["n"]
        if failed >= 2:
            raise GatewayError("budget_exhausted", "logical task infrastructure attempt ceiling reached")
        active = conn.execute("SELECT 1 FROM autonomy_turn_admissions WHERE run_id=%s AND turn<>%s "
            "AND state IN ('admitted','launched','unknown') LIMIT 1", (run_id, turn)).fetchone()
        if active:
            raise GatewayError("indeterminate", "another turn requires receipt reconciliation")
        if prior:
            conn.execute("UPDATE autonomy_turn_admissions SET attempt_id=%s,state='admitted',receipt_hash=NULL,turn_counted=false,provider_observed=false "
                         "WHERE run_id=%s AND turn=%s", (attempt_id, run_id, turn))
        else:
            if budget["turns_used"] >= budget["max_provider_turns"]:
                raise GatewayError("budget_exhausted", "root agent-turn ceiling reached")
            conn.execute("INSERT INTO autonomy_turn_admissions(run_id,turn,root_run_id,attempt_id,state) "
                         "VALUES(%s,%s,%s,%s,'admitted')", (run_id, turn, root, attempt_id))
        return {"new": True, "state": "admitted", "attempt_id": str(attempt_id),
                "remaining_seconds": budget["remaining_seconds"],"deadline_at":budget["deadline_at"].isoformat()}

    @classmethod
    def mark_launched(cls, conn, attempt_id):
        binding = conn.execute("SELECT run_id FROM autonomy_turn_admissions WHERE attempt_id=%s", (attempt_id,)).fetchone()
        if not binding:
            raise GatewayError("not_found", "attempt admission not found")
        root, budget = cls._lock(conn, binding["run_id"])
        row = conn.execute("SELECT state FROM autonomy_turn_admissions WHERE attempt_id=%s FOR UPDATE", (attempt_id,)).fetchone()
        if row["state"] != "admitted":
            raise GatewayError("conflict", "provider launch is not authorized by a new admission")
        if budget["turns_used"] >= budget["max_provider_turns"]:
            raise GatewayError("budget_exhausted", "root agent-turn ceiling reached")
        conn.execute("UPDATE autonomy_root_budgets SET turns_used=turns_used+1 WHERE root_run_id=%s", (root,))
        conn.execute("UPDATE autonomy_turn_admissions SET state='launched',turn_counted=true WHERE attempt_id=%s", (attempt_id,))

    @staticmethod
    def observe_provider_start(conn, attempt_id):
        row = conn.execute("UPDATE autonomy_turn_admissions SET provider_observed=true WHERE attempt_id=%s "
                           "AND state IN ('launched','unknown') RETURNING run_id", (attempt_id,)).fetchone()
        if not row:
            raise GatewayError("conflict", "provider start had no authorized launch fence")

    @classmethod
    def finish(cls, conn, attempt_id, *, disposition, receipt_hash, terminal_receipt_verified=False,
               verified_not_started=False, admission_contention=False):
        if (disposition not in {"complete", "unknown", "not_started_failed"}
                or not isinstance(receipt_hash, str) or not re.fullmatch(r"[0-9a-f]{64}", receipt_hash)
                or type(admission_contention) is not bool):
            raise GatewayError("invalid_input", "verified attempt disposition and receipt required")
        if admission_contention and (disposition != "not_started_failed"
                                     or verified_not_started is not True
                                     or terminal_receipt_verified is not True):
            raise GatewayError("indeterminate", "admission contention requires verified not-started terminal receipt")
        binding=conn.execute("SELECT run_id FROM autonomy_turn_admissions WHERE attempt_id=%s",(attempt_id,)).fetchone()
        if not binding:
            raise GatewayError("not_found", "attempt admission not found")
        root, _, _=cls.lock_root(conn,binding["run_id"])
        row = conn.execute("SELECT run_id,state,receipt_hash,provider_observed,turn_counted FROM autonomy_turn_admissions WHERE attempt_id=%s FOR UPDATE",
                           (attempt_id,)).fetchone()
        if not row:
            raise GatewayError("not_found", "attempt admission not found")
        if row["state"] in {"complete", "not_started_failed"}:
            if row["state"] != disposition or row["receipt_hash"] != receipt_hash:
                raise GatewayError("conflict", "attempt disposition is immutable")
            return
        if disposition == "not_started_failed" and row["state"] != "admitted":
            if (row["provider_observed"] or verified_not_started is not True
                    or terminal_receipt_verified is not True):
                raise GatewayError("indeterminate", "a possible provider launch cannot be retried automatically")
        if disposition == "complete" and (row["state"] not in {"launched","unknown"} or not row["provider_observed"]
                                           or terminal_receipt_verified is not True):
            raise GatewayError("indeterminate", "completion requires observed provider start and verified terminal receipt")
        conn.execute("UPDATE autonomy_turn_admissions SET state=%s,receipt_hash=%s WHERE attempt_id=%s",
                     (disposition, receipt_hash, attempt_id))
        if disposition == "not_started_failed":
            if row["turn_counted"]:
                conn.execute("UPDATE autonomy_root_budgets SET turns_used=turns_used-1 WHERE root_run_id=%s",(root,))
                conn.execute("UPDATE autonomy_turn_admissions SET turn_counted=false WHERE attempt_id=%s",(attempt_id,))
            if not admission_contention:
                conn.execute("INSERT INTO autonomy_infra_failures(attempt_id,run_id) VALUES(%s,%s) ON CONFLICT DO NOTHING",
                             (attempt_id, row["run_id"]))
