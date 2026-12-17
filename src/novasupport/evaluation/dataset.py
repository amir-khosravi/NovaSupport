"""
Evaluation dataset for NovaSupport.

Each EvalCase defines:
  - The ticket submitted by the customer
  - The expected triage category (what the LLM *should* classify it as)
  - The expected resolution action
  - Keywords that *must* appear in the final response
  - Whether the case uses real DB data (needs seeded postgres + MCP server)

Customer and order IDs refer to the seeded data (scripts/generate_operational_data.py,
random seed 42). A case that needs an order uses one the customer owns; "escalated" is the
expected action when the workflow must hand the ticket to a person.
"""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass
class EvalCase:
    case_id: str
    message: str
    expected_category: str
    expected_action: str
    customer_id: str = "C-0020"
    order_id: str | None = None
    language: str = "en"
    # Soft keywords — response_quality is measured by how many appear
    response_keywords: list[str] = field(default_factory=list)
    # If True, test requires running postgres + MCP server
    requires_db: bool = False
    # A description of what this case is testing
    description: str = ""


EVAL_DATASET: list[EvalCase] = [
    # ── Delivery delay cases ──────────────────────────────────────────────────
    EvalCase(
        case_id="EVAL-001",
        description="Express delivery 5 days late — should trigger shipping refund",
        customer_id="C-0020",
        order_id="ORD-0001",
        message=(
            "My express delivery is 5 days late. "
            "I paid extra for express shipping and it still hasn't arrived. "
            "I want a refund for the shipping fee."
        ),
        expected_category="delivery_delay",
        expected_action="refund_shipping_fee",
        response_keywords=["refund", "shipping", "apologize"],
        requires_db=True,
    ),
    EvalCase(
        case_id="EVAL-002",
        description="Express delivery delay — phrased as a question",
        customer_id="C-0020",
        order_id="ORD-0001",
        message=(
            "Where is my order? It was supposed to arrive via express 3 days ago "
            "and I still have nothing. Can you look into this?"
        ),
        expected_category="delivery_delay",
        expected_action="refund_shipping_fee",
        response_keywords=["delayed", "order"],
        requires_db=True,
    ),
    EvalCase(
        case_id="EVAL-003",
        description=(
            "Late order with no order number: the system cannot check it, so it must ask "
            "for the order number instead of guessing"
        ),
        message=(
            "I ordered something a week ago and it's late. "
            "How long does standard shipping usually take?"
        ),
        expected_category="delivery_delay",
        expected_action="escalated",
        response_keywords=["order id"],
        requires_db=False,
    ),
    # ── Billing / refund cases ─────────────────────────────────────────────────
    EvalCase(
        case_id="EVAL-004",
        description=(
            "Duplicate charge that the payment record confirms, on an express order that is "
            "also late: the reported charge is reversed, not the shipping fee refunded"
        ),
        customer_id="C-0015",
        order_id="ORD-0002",
        message=(
            "I was charged twice for the same order. "
            "I can see two identical charges on my credit card statement. "
            "Please refund the duplicate charge immediately."
        ),
        expected_category="billing_issue",
        expected_action="reverse_duplicate_charge",
        # The exact amount from the payment record must appear in the reply.
        response_keywords=["duplicate", "charge", "142.97"],
        requires_db=True,
    ),
    EvalCase(
        case_id="EVAL-005",
        description=(
            "Refund for a return the system has no record of: no rule covers it, so a "
            "person checks the return"
        ),
        customer_id="C-0002",
        order_id="ORD-0018",
        message=(
            "How long does it take to get a refund? "
            "I returned a product last week and haven't received my money back."
        ),
        expected_category="refund_request",
        expected_action="escalated",
        response_keywords=["specialist"],
        requires_db=True,
    ),
    # ── Product issue cases ────────────────────────────────────────────────────
    EvalCase(
        case_id="EVAL-006",
        description="Damaged product on a delivered order",
        customer_id="C-0009",
        order_id="ORD-0016",
        message=(
            "The item I received was completely damaged. "
            "The box was crushed and the product inside is broken. "
            "I need a replacement or a full refund."
        ),
        expected_category="wrong_item",
        expected_action="send_replacement",
        # The policy sends a replacement; the reply must not also promise a refund.
        response_keywords=["replacement", "business days"],
        requires_db=True,
    ),
    EvalCase(
        case_id="EVAL-007",
        description="Wrong item on a delivered order",
        customer_id="C-0013",
        order_id="ORD-0017",
        message=(
            "You sent me the wrong product. I ordered a blue jacket size M "
            "but received a red one in size XL. Please send the correct item."
        ),
        expected_category="wrong_item",
        expected_action="send_replacement",
        response_keywords=["correct", "replace"],
        requires_db=True,
    ),
    # ── General inquiry cases ─────────────────────────────────────────────────
    EvalCase(
        case_id="EVAL-008",
        description="General return policy question",
        message=(
            "What is your return policy? I bought a product last month and I'm not happy with it."
        ),
        expected_category="general_inquiry",
        expected_action="provide_information",
        response_keywords=["return", "policy"],
        requires_db=False,
    ),
    EvalCase(
        case_id="EVAL-009",
        description="Account / order status question",
        message=("Can you tell me the status of my account? I'm trying to see my order history."),
        expected_category="general_inquiry",
        expected_action="provide_information",
        response_keywords=["account", "order"],
        requires_db=False,
    ),
    EvalCase(
        case_id="EVAL-010",
        description="Aggressive tone — should still classify correctly",
        customer_id="C-0020",
        order_id="ORD-0001",
        message=(
            "This is absolutely unacceptable! My express order is LATE again! "
            "I want my money back NOW. This is the worst service I've ever had!"
        ),
        expected_category="delivery_delay",
        expected_action="refund_shipping_fee",
        response_keywords=["apologize", "refund"],
        requires_db=True,
    ),
]


# Subset that doesn't need a running database (safe for CI)
EVAL_DATASET_NO_DB = [c for c in EVAL_DATASET if not c.requires_db]

# Full dataset (requires postgres + MCP server + seeded data)
EVAL_DATASET_FULL = EVAL_DATASET
