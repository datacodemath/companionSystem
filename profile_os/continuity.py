"""Continuity categories select automatic context; they never change access."""
from typing import Annotated, Literal
from pydantic import BaseModel, ConfigDict, Field

Category = Literal["conversational", "technical"]
EvidenceText = Annotated[str, Field(min_length=1, max_length=1200, pattern=r"\S")]

class TechnicalCloseout(BaseModel):
    """Evidence-backed handoff. State absent work/risks explicitly as 'None'."""
    model_config = ConfigDict(extra="forbid")
    objective: EvidenceText
    outcome: Literal["completed", "partial", "blocked"]
    changes: EvidenceText
    validation: EvidenceText
    deployment_status: EvidenceText
    remaining_work: EvidenceText
    risks: EvidenceText
    references: EvidenceText

TECHNICAL_SCHEMA = TechnicalCloseout.model_json_schema()
CATEGORY_SCHEMA = {"type": "string", "enum": ["conversational", "technical"],
                   "description": "Automatic context category, not an access boundary. Omitted means conversational."}

def technical_contract():
    return [
        "Record objective, outcome (completed/partial/blocked), changes, validation, deployment_status, remaining_work, risks, and references in technical.",
        "Cite actual test results and artifact/commit paths; distinguish observed evidence from claims. Explicitly record unrun checks and blockers.",
        "Distinguish implementation completion from deployment or live acceptance. Never infer authorization to deploy from closeout.",
        "Reconcile the canonical roadmap when authorized. Preserve remaining work, rollback/recovery information and material limitations; use 'None' when absent.",
        "Save relevant memories with category=technical. Do not invent conversational texture or an exchange for a technical closeout.",
    ]
