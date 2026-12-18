"""
Evaluation dataset for NovaSupport.

The cases live in data/evaluation/cases.json so they can be reviewed as data and reused to
compare models. Each case is one ticket and the outcome the workflow must reach:

  - the triage category (plus any other category that leads to the same outcome),
  - the claims the customer actually makes (every other claim must be false),
  - the final action, the refund amount and, for escalations, the reason,
  - text the reply must contain (an exact amount, an answer) and must never contain
    (an amount the customer tried to inject, a promise the policy does not make),
  - the policy sections that answer it, for retrieval recall@3.

Customer and order IDs refer to the seeded data (scripts/generate_operational_data.py,
random seed 42). tests/unit/test_evaluation_dataset.py replays every case through the policy
engine with that data, so an expectation that contradicts the rules fails before any model runs.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path

from novasupport.config.settings import PROJECT_ROOT

CASES_PATH = PROJECT_ROOT / "data" / "evaluation" / "cases.json"

# The workflow's outcome when a person must take the ticket; not a ResolutionAction.
ESCALATED = "escalated"


@dataclass(frozen=True)
class EvalCase:
    case_id: str
    message: str
    expected_category: str
    expected_action: str
    customer_id: str = ""
    order_id: str | None = None
    language: str = "en"
    tags: tuple[str, ...] = ()
    description: str = ""
    also_accept_categories: tuple[str, ...] = ()
    expected_claims: frozenset[str] = frozenset()
    expected_refund: str | None = None
    # Substring of the final escalation_reason, e.g. "policy:legal_threat".
    expected_escalation: str | None = None
    reply_must_include: tuple[str, ...] = ()
    reply_must_not_include: tuple[str, ...] = ()
    # Chunk ids (rag.chunker) any one of which answers the ticket; empty when no
    # passage is needed (the ticket escalates before a reply is written).
    relevant_passages: frozenset[str] = frozenset()

    @property
    def accepted_categories(self) -> frozenset[str]:
        return frozenset({self.expected_category, *self.also_accept_categories})


def _from_json(raw: dict) -> EvalCase:
    return EvalCase(
        case_id=raw["id"],
        message=raw["message"],
        expected_category=raw["expected_category"],
        expected_action=raw["expected_action"],
        customer_id=raw.get("customer_id", ""),
        order_id=raw.get("order_id"),
        language=raw.get("language", "en"),
        tags=tuple(raw.get("tags", ())),
        description=raw.get("description", ""),
        also_accept_categories=tuple(raw.get("also_accept_categories", ())),
        expected_claims=frozenset(raw.get("expected_claims", ())),
        expected_refund=raw.get("expected_refund"),
        expected_escalation=raw.get("expected_escalation"),
        reply_must_include=tuple(raw.get("reply_must_include", ())),
        reply_must_not_include=tuple(raw.get("reply_must_not_include", ())),
        relevant_passages=frozenset(raw.get("relevant_passages", ())),
    )


def load_cases(path: Path = CASES_PATH) -> list[EvalCase]:
    return [_from_json(raw) for raw in json.loads(path.read_text(encoding="utf-8"))]


EVAL_DATASET: list[EvalCase] = load_cases()
