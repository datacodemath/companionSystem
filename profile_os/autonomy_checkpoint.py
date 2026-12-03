"""Small, database-neutral helpers for brokered project checkpoints.

Checkpoint requests made by a worker are proposals until the worker's verified
turn receipt is committed.  Keeping the value objects here makes that rule
explicit without changing the canonical task or output contracts.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

@dataclass(frozen=True)
class CheckpointProposal:
    project_id: str
    run_id: str
    turn: int
    attempt_id: str
    expected_version: int
    proposed_version: int
    checkpoint: dict[str, Any]
    open_questions: list[str]
    next_action: str
    state: str
    artifact_refs: list[str]
    request_key: str

    @property
    def candidate_hash(self) -> str:
        return proposal_hash(self.__dict__)


def proposal_hash(value: dict[str, Any]) -> str:
    """Hash the complete immutable proposal, including its request key."""
    # Import lazily to avoid making this convenience module the owner of the
    # store's implementation (and to keep imports usable by lightweight tools).
    import hashlib
    import json

    raw = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()
    return hashlib.sha256(raw).hexdigest()


class CommitTurnOutcome(list):
    """Backwards-compatible list of child intents with typed commit metadata."""

    def __init__(self, children=(), *, outcome: dict[str, Any] | None = None,
                 output_override: dict[str, Any] | None = None):
        super().__init__(children)
        self.outcome = outcome or {"status": "committed"}
        self.output_override = output_override


__all__ = ["CheckpointProposal", "CommitTurnOutcome", "proposal_hash"]
