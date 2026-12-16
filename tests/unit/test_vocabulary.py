"""One vocabulary for ticket categories and resolution actions across every module."""

from __future__ import annotations

import pytest

from novasupport.agents.resolver import ResolverResult
from novasupport.agents.triage import TriageResult
from novasupport.evaluation.dataset import EVAL_DATASET
from novasupport.rag.retriever import CATEGORY_QUERIES
from novasupport.streaming.schemas import (
    AgentCommand,
    ResolutionAction,
    TaskType,
    TicketCategory,
    new_id,
)
from novasupport.worker.handlers import registry

CATEGORIES = {c.value for c in TicketCategory}
ACTIONS = {a.value for a in ResolutionAction}


def _schema_enum(model: type, field: str) -> set[str]:
    schema = model.model_json_schema()
    prop = schema["properties"][field]
    if "$ref" in prop:
        prop = schema["$defs"][prop["$ref"].rsplit("/", 1)[1]]
    return set(prop["enum"])


def test_llm_triage_uses_the_shared_categories() -> None:
    assert _schema_enum(TriageResult, "category") == CATEGORIES


def test_llm_resolver_uses_the_shared_actions() -> None:
    assert _schema_enum(ResolverResult, "recommended_action") == ACTIONS


def test_every_category_has_a_retrieval_query() -> None:
    assert set(CATEGORY_QUERIES) == CATEGORIES


@pytest.mark.parametrize("case", EVAL_DATASET, ids=lambda c: c.case_id)
def test_eval_cases_use_the_shared_vocabulary(case) -> None:
    assert case.expected_category in CATEGORIES
    assert case.expected_action in ACTIONS


@pytest.mark.parametrize(
    "message",
    [
        "My express order is late",
        "I want my money back",
        "The item arrived damaged",
        "I was charged twice",
        "How do I reset my password?",
    ],
)
async def test_keyword_fallback_triage_returns_shared_categories(message: str) -> None:
    cmd = AgentCommand(
        workflow_id=new_id(),
        ticket_id="TKT-V",
        task_type=TaskType.TRIAGE_TICKET,
        payload={"message": message},
        correlation_id=new_id(),
    )
    result = await registry.dispatch(cmd)  # no API key in unit tests -> keyword fallback
    assert result["category"] in CATEGORIES
