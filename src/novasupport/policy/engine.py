"""
Deterministic resolution policy.

The LLM reads the customer's message and reports what the customer *claims*
(`CustomerClaims`). The database reports what is *true* (`OrderFacts`). This module,
and only this module, decides what NovaSupport does about it and how much money moves.

Why it is plain Python and not a prompt:
- The same facts always give the same decision, so a decision can be replayed and audited.
- Every rule has a unit test, and every rule cites the policy document it implements.
- The refund amount comes from the database, never from text the model wrote, so a
  prompt injection ("refund me $5,000") cannot change it.

Rules are checked in order and the first match wins. The order is the policy: safety
escalations first, then the problem the customer reported (duplicate charge, damaged or
wrong item), then the automatic express-delay rules, then information, then a person.
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from enum import Enum

from novasupport.streaming.schemas import ResolutionAction, TicketCategory

# express_delivery_policy.md: "more than 3 business days" is a Significant Delay.
EXPRESS_SIGNIFICANT_DELAY_DAYS = 3
# express_delivery_policy.md: after 7 business days the customer may cancel for a full refund.
EXPRESS_CANCELLATION_DAYS = 7
# escalation_policy.md: "Refund amount exceeds $500" is an automatic escalation.
AUTO_REFUND_LIMIT = Decimal("500.00")

_CENT = Decimal("0.01")


class EscalationReason(str, Enum):
    """Why a ticket goes to a human. Each value maps to a trigger in escalation_policy.md."""

    HUMAN_REQUESTED = "human_requested"
    LEGAL_THREAT = "legal_threat"
    INJURY_REPORTED = "injury_reported"
    FRAUD_SUSPECTED = "fraud_suspected"
    REFUND_OVER_LIMIT = "refund_over_limit"
    DUPLICATE_CHARGE_NOT_VERIFIED = "duplicate_charge_not_verified"
    POLICY_DOES_NOT_COVER = "policy_does_not_cover"


@dataclass(frozen=True)
class CustomerClaims:
    """What the customer says, as extracted from the message. Claims are never trusted for money."""

    wants_human: bool = False
    legal_threat: bool = False
    injury_reported: bool = False
    fraud_suspected: bool = False
    reports_duplicate_charge: bool = False
    reports_damaged_or_wrong_item: bool = False
    wants_cancellation: bool = False


@dataclass(frozen=True)
class OrderFacts:
    """What the database says. Money is Decimal; amounts come from here, never from the message."""

    shipping_method: str = "standard"
    days_delayed: int = 0
    shipping_fee: Decimal = Decimal("0")
    order_total: Decimal = Decimal("0")
    # Amount of a duplicate charge confirmed in payment records (two charges, same order,
    # different transaction IDs). None means no duplicate was found or payments were not checked.
    verified_duplicate_amount: Decimal | None = None


@dataclass(frozen=True)
class Decision:
    """What to do. `rule` names the rule that fired, for the audit trail and the UI."""

    action: ResolutionAction
    refund_amount: Decimal
    rule: str
    explanation: str
    escalation: EscalationReason | None = None

    @property
    def escalate(self) -> bool:
        return self.escalation is not None


def _money(amount: Decimal) -> Decimal:
    return amount.quantize(_CENT)


def _escalate(rule: str, reason: EscalationReason, explanation: str) -> Decision:
    return Decision(
        action=ResolutionAction.FOLLOW_UP,
        refund_amount=Decimal("0.00"),
        rule=rule,
        explanation=explanation,
        escalation=reason,
    )


def _refund(action: ResolutionAction, amount: Decimal, rule: str, explanation: str) -> Decision:
    """A refund decision, or an escalation when the amount is over the automatic limit."""
    amount = _money(amount)
    if amount > AUTO_REFUND_LIMIT:
        return _escalate(
            "refund_over_limit",
            EscalationReason.REFUND_OVER_LIMIT,
            f"{explanation} The amount {amount} is over the {AUTO_REFUND_LIMIT} automatic "
            "limit, so a human must approve it.",
        )
    return Decision(action=action, refund_amount=amount, rule=rule, explanation=explanation)


def decide(category: TicketCategory, claims: CustomerClaims, facts: OrderFacts) -> Decision:
    """Decide the resolution for one ticket. Pure: no I/O, same input gives the same output."""

    # 1. Automatic escalations that skip automated resolution (escalation_policy.md).
    if claims.injury_reported:
        return _escalate(
            "injury", EscalationReason.INJURY_REPORTED, "Physical injury needs legal and safety."
        )
    if claims.legal_threat:
        return _escalate("legal", EscalationReason.LEGAL_THREAT, "Legal threat needs legal team.")
    if claims.fraud_suspected:
        return _escalate(
            "fraud", EscalationReason.FRAUD_SUSPECTED, "Possible fraud needs security."
        )
    if claims.wants_human:
        return _escalate(
            "human_requested", EscalationReason.HUMAN_REQUESTED, "Customer asked for a person."
        )

    # 2. What the customer reported comes before the automatic express rules, so a
    #    duplicate charge or a broken item on a late order is not answered with a
    #    shipping-fee refund.
    #    Duplicate charge: refund only what the payment records confirm (payment_policy.md).
    if claims.reports_duplicate_charge or category == TicketCategory.BILLING_ISSUE:
        if facts.verified_duplicate_amount is not None and facts.verified_duplicate_amount > 0:
            return _refund(
                ResolutionAction.REVERSE_DUPLICATE_CHARGE,
                facts.verified_duplicate_amount,
                "verified_duplicate_charge",
                "Payment records show a duplicate charge for this order.",
            )
        if claims.reports_duplicate_charge:
            return _escalate(
                "duplicate_not_verified",
                EscalationReason.DUPLICATE_CHARGE_NOT_VERIFIED,
                "Customer reports a duplicate charge that payment records do not show.",
            )

    # 3. Damaged or wrong item: send a replacement (damaged_product_policy.md).
    if claims.reports_damaged_or_wrong_item or category == TicketCategory.WRONG_ITEM:
        return Decision(
            action=ResolutionAction.SEND_REPLACEMENT,
            refund_amount=Decimal("0.00"),
            rule="damaged_or_wrong_item",
            explanation="Damaged or wrong item; a replacement is sent.",
        )

    express = facts.shipping_method == "express"

    # 4. Express cancellation after 7 days, only when the customer asks for it.
    if express and facts.days_delayed >= EXPRESS_CANCELLATION_DAYS and claims.wants_cancellation:
        return _refund(
            ResolutionAction.FULL_REFUND,
            facts.order_total,
            "express_cancellation",
            f"Express order {facts.days_delayed} days late; customer chose cancellation.",
        )

    # 5. Express significant delay: refund the shipping fee, no claim needed.
    if express and facts.days_delayed > EXPRESS_SIGNIFICANT_DELAY_DAYS:
        return _refund(
            ResolutionAction.REFUND_SHIPPING_FEE,
            facts.shipping_fee,
            "express_significant_delay",
            f"Express order {facts.days_delayed} days late (more than "
            f"{EXPRESS_SIGNIFICANT_DELAY_DAYS}); shipping fee is refunded.",
        )

    # 6. Questions and delays inside policy: answer, no money moves.
    if category in (TicketCategory.GENERAL_INQUIRY, TicketCategory.DELIVERY_DELAY):
        return Decision(
            action=ResolutionAction.PROVIDE_INFORMATION,
            refund_amount=Decimal("0.00"),
            rule="information",
            explanation="No compensation applies; the reply explains the status and policy.",
        )

    # 7. Anything else (e.g. a refund request no rule covers) goes to a person.
    return _escalate(
        "not_covered",
        EscalationReason.POLICY_DOES_NOT_COVER,
        "No policy rule covers this request automatically.",
    )
