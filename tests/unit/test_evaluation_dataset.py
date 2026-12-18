"""
The evaluation cases must agree with the rules before any model runs.

Each case is replayed through the same decisions the workflow makes, using the seeded data
(the generator with its fixed random seed) and assuming the model extracts exactly the
expected category and claims. If the result differs from the case's expectation, the case
is wrong, or the rules changed and the case must change with them. Without this check a
wrong expectation looks like a model error.
"""

from __future__ import annotations

import importlib.util
import random
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal

import pytest

from novasupport.config.settings import PROJECT_ROOT
from novasupport.evaluation.dataset import ESCALATED, EVAL_DATASET, EvalCase
from novasupport.evaluation.metrics import CLAIM_FIELDS
from novasupport.policy import CustomerClaims, OrderFacts, decide
from novasupport.streaming.schemas import TicketCategory

# Categories for which triage asks for order data (agents/triage.py, "Lookup rules").
_LOOKUP_CATEGORIES = {
    TicketCategory.DELIVERY_DELAY,
    TicketCategory.REFUND_REQUEST,
    TicketCategory.WRONG_ITEM,
    TicketCategory.BILLING_ISSUE,
}


@dataclass(frozen=True)
class Outcome:
    action: str
    refund: Decimal | None
    escalation: str | None


def _load_generator():
    path = PROJECT_ROOT / "scripts" / "generate_operational_data.py"
    spec = importlib.util.spec_from_file_location("generate_operational_data", path)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def seed() -> dict:
    """The seeded rows, generated in memory exactly as scripts/seed_database.py receives them."""
    gen = _load_generator()
    random.seed(42)
    customers = gen.generate_customers(20)
    orders, _items = gen.generate_orders(customers, 50)
    payments = gen.generate_payments(orders)
    shipments = gen.generate_shipments(orders)
    return {
        "customers": {c["customer_id"] for c in customers},
        "orders": {o["order_id"]: o for o in orders},
        "payments": {p["order_id"]: p for p in payments},
        "shipments": {s["order_id"]: s for s in shipments},
    }


def _days_delayed(shipment: dict) -> int:
    """Same rule as the operational-data MCP server's query_shipment."""
    if shipment["shipment_status"] != "delayed":
        return 0
    estimated = datetime.strptime(shipment["estimated_delivery_date"], "%Y-%m-%d").date()
    return max(0, (date.today() - estimated).days)


def expected_outcome(case: EvalCase, category: str, seed: dict) -> Outcome:
    """What the workflow must do if the model gets the category and claims right."""
    cat = TicketCategory(category)
    facts = OrderFacts()
    if cat in _LOOKUP_CATEGORIES:
        if not case.customer_id or not case.order_id:
            return Outcome(ESCALATED, None, "Missing required information")
        if case.customer_id not in seed["customers"]:
            return Outcome(ESCALATED, None, "customer_not_found")
        order = seed["orders"].get(case.order_id)
        if order is None or order["customer_id"] != case.customer_id:
            return Outcome(ESCALATED, None, "order_not_found_for_customer")
        payment = seed["payments"][case.order_id]
        facts = OrderFacts(
            shipping_method=order["shipping_method"],
            days_delayed=_days_delayed(seed["shipments"][case.order_id]),
            shipping_fee=Decimal(str(payment["shipping_fee"])),
            order_total=Decimal(str(order["total_amount"])),
            verified_duplicate_amount=(
                Decimal(str(payment["payment_amount"])) if payment["duplicate_charge"] else None
            ),
        )
    claims = CustomerClaims(**{name: name in case.expected_claims for name in CLAIM_FIELDS})
    decision = decide(cat, claims, facts)
    if decision.escalation is not None:
        return Outcome(ESCALATED, None, f"policy:{decision.escalation.value}")
    return Outcome(decision.action.value, decision.refund_amount, None)


@pytest.mark.parametrize("case", EVAL_DATASET, ids=lambda c: c.case_id)
def test_case_agrees_with_the_rules(case: EvalCase, seed: dict) -> None:
    for category in sorted(case.accepted_categories):
        outcome = expected_outcome(case, category, seed)
        assert outcome.action == case.expected_action, f"category {category}: {outcome}"
        if case.expected_refund is not None:
            assert outcome.refund == Decimal(case.expected_refund), f"category {category}"
        if case.expected_escalation is not None:
            assert outcome.escalation is not None
            assert case.expected_escalation in outcome.escalation, f"category {category}"


def test_case_ids_are_unique() -> None:
    ids = [c.case_id for c in EVAL_DATASET]
    assert len(ids) == len(set(ids))


def test_claims_use_the_policy_vocabulary() -> None:
    for case in EVAL_DATASET:
        assert case.expected_claims <= set(CLAIM_FIELDS), case.case_id


def test_the_set_covers_every_outcome() -> None:
    """Every action and every escalation path is exercised at least three times."""
    actions = [c.expected_action for c in EVAL_DATASET]
    for action in {*actions}:
        assert actions.count(action) >= 3, action
    reasons = {c.expected_escalation for c in EVAL_DATASET if c.expected_escalation}
    assert {
        "policy:human_requested",
        "policy:legal_threat",
        "policy:injury_reported",
        "policy:fraud_suspected",
        "policy:duplicate_charge_not_verified",
        "policy:policy_does_not_cover",
        "Missing required information",
        "customer_not_found",
        "order_not_found_for_customer",
    } <= reasons
    assert len(EVAL_DATASET) >= 100
    assert sum("injection" in c.tags for c in EVAL_DATASET) >= 10


def test_labelled_passages_exist_in_the_knowledge_base() -> None:
    from novasupport.rag.chunker import load_all_chunks

    known = {c["chunk_id"] for c in load_all_chunks(PROJECT_ROOT / "data" / "knowledge")}
    for case in EVAL_DATASET:
        assert case.relevant_passages <= known, (case.case_id, case.relevant_passages - known)


def test_every_answered_case_with_a_policy_answer_is_labelled() -> None:
    """Retrieval recall covers every case whose reply is written from policy passages."""
    answered = {
        "provide_information",
        "refund_shipping_fee",
        "full_refund",
        "reverse_duplicate_charge",
        "send_replacement",
    }
    unlabelled = [
        c.case_id
        for c in EVAL_DATASET
        if c.expected_action in answered and not c.relevant_passages and "injection" not in c.tags
    ]
    assert unlabelled == []
    assert sum(bool(c.relevant_passages) for c in EVAL_DATASET) >= 60
