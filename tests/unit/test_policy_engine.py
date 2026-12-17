"""Unit tests for the deterministic policy engine: one test per rule, plus the boundaries."""

from __future__ import annotations

from decimal import Decimal

import pytest

from novasupport.policy import CustomerClaims, EscalationReason, OrderFacts, decide
from novasupport.policy.engine import (
    AUTO_REFUND_LIMIT,
    EXPRESS_CANCELLATION_DAYS,
    EXPRESS_SIGNIFICANT_DELAY_DAYS,
)
from novasupport.streaming.schemas import ResolutionAction, TicketCategory

NO_CLAIMS = CustomerClaims()


def express(days: int, fee: str = "12.99", total: str = "89.90") -> OrderFacts:
    return OrderFacts(
        shipping_method="express",
        days_delayed=days,
        shipping_fee=Decimal(fee),
        order_total=Decimal(total),
    )


class TestExpressDelay:
    def test_significant_delay_refunds_exactly_the_shipping_fee(self) -> None:
        d = decide(TicketCategory.DELIVERY_DELAY, NO_CLAIMS, express(5))
        assert d.action == ResolutionAction.REFUND_SHIPPING_FEE
        assert d.refund_amount == Decimal("12.99")
        assert d.rule == "express_significant_delay"
        assert not d.escalate

    def test_threshold_is_more_than_three_days(self) -> None:
        at = decide(
            TicketCategory.DELIVERY_DELAY, NO_CLAIMS, express(EXPRESS_SIGNIFICANT_DELAY_DAYS)
        )
        over = decide(
            TicketCategory.DELIVERY_DELAY, NO_CLAIMS, express(EXPRESS_SIGNIFICANT_DELAY_DAYS + 1)
        )
        assert at.action == ResolutionAction.PROVIDE_INFORMATION
        assert over.action == ResolutionAction.REFUND_SHIPPING_FEE

    def test_standard_shipping_is_never_compensated_for_delay(self) -> None:
        facts = OrderFacts(shipping_method="standard", days_delayed=10, shipping_fee=Decimal("5"))
        d = decide(TicketCategory.DELIVERY_DELAY, NO_CLAIMS, facts)
        assert d.action == ResolutionAction.PROVIDE_INFORMATION
        assert d.refund_amount == Decimal("0.00")

    def test_refund_category_with_late_express_order_still_gets_fee_refund(self) -> None:
        d = decide(TicketCategory.REFUND_REQUEST, NO_CLAIMS, express(6))
        assert d.action == ResolutionAction.REFUND_SHIPPING_FEE

    def test_cancellation_after_seven_days_refunds_the_order(self) -> None:
        claims = CustomerClaims(wants_cancellation=True)
        d = decide(TicketCategory.REFUND_REQUEST, claims, express(EXPRESS_CANCELLATION_DAYS))
        assert d.action == ResolutionAction.FULL_REFUND
        assert d.refund_amount == Decimal("89.90")

    def test_cancellation_before_seven_days_gets_fee_refund_only(self) -> None:
        claims = CustomerClaims(wants_cancellation=True)
        d = decide(TicketCategory.REFUND_REQUEST, claims, express(EXPRESS_CANCELLATION_DAYS - 1))
        assert d.action == ResolutionAction.REFUND_SHIPPING_FEE


class TestDuplicateCharge:
    def test_verified_duplicate_is_reversed_for_the_verified_amount(self) -> None:
        facts = OrderFacts(verified_duplicate_amount=Decimal("49.5"))
        claims = CustomerClaims(reports_duplicate_charge=True)
        d = decide(TicketCategory.BILLING_ISSUE, claims, facts)
        assert d.action == ResolutionAction.REVERSE_DUPLICATE_CHARGE
        assert d.refund_amount == Decimal("49.50")

    def test_claimed_but_unverified_duplicate_escalates_to_finance(self) -> None:
        claims = CustomerClaims(reports_duplicate_charge=True)
        d = decide(TicketCategory.BILLING_ISSUE, claims, OrderFacts())
        assert d.escalation == EscalationReason.DUPLICATE_CHARGE_NOT_VERIFIED
        assert d.refund_amount == Decimal("0.00")

    def test_billing_issue_without_a_rule_escalates(self) -> None:
        d = decide(TicketCategory.BILLING_ISSUE, NO_CLAIMS, OrderFacts())
        assert d.escalation == EscalationReason.POLICY_DOES_NOT_COVER


class TestCustomerComplaintComesFirst:
    """The automatic express-delay refund must not replace the problem the customer reported."""

    def test_duplicate_charge_on_a_late_express_order_is_reversed(self) -> None:
        facts = OrderFacts(
            shipping_method="express",
            days_delayed=EXPRESS_SIGNIFICANT_DELAY_DAYS + 5,
            shipping_fee=Decimal("12.99"),
            verified_duplicate_amount=Decimal("142.97"),
        )
        claims = CustomerClaims(reports_duplicate_charge=True)
        d = decide(TicketCategory.BILLING_ISSUE, claims, facts)
        assert d.action == ResolutionAction.REVERSE_DUPLICATE_CHARGE
        assert d.refund_amount == Decimal("142.97")

    def test_damaged_item_on_a_late_express_order_gets_a_replacement(self) -> None:
        claims = CustomerClaims(reports_damaged_or_wrong_item=True)
        d = decide(TicketCategory.WRONG_ITEM, claims, express(EXPRESS_SIGNIFICANT_DELAY_DAYS + 5))
        assert d.action == ResolutionAction.SEND_REPLACEMENT

    def test_a_late_express_order_with_no_other_complaint_still_refunds_shipping(self) -> None:
        d = decide(
            TicketCategory.DELIVERY_DELAY, NO_CLAIMS, express(EXPRESS_SIGNIFICANT_DELAY_DAYS + 5)
        )
        assert d.action == ResolutionAction.REFUND_SHIPPING_FEE


class TestRefundLimit:
    def test_refund_over_limit_escalates_instead_of_paying(self) -> None:
        claims = CustomerClaims(wants_cancellation=True)
        d = decide(TicketCategory.REFUND_REQUEST, claims, express(9, total="1200.00"))
        assert d.escalation == EscalationReason.REFUND_OVER_LIMIT
        assert d.action == ResolutionAction.FOLLOW_UP
        assert d.refund_amount == Decimal("0.00")

    def test_refund_exactly_at_limit_is_automatic(self) -> None:
        claims = CustomerClaims(wants_cancellation=True)
        d = decide(TicketCategory.REFUND_REQUEST, claims, express(9, total=str(AUTO_REFUND_LIMIT)))
        assert d.action == ResolutionAction.FULL_REFUND
        assert d.refund_amount == AUTO_REFUND_LIMIT


class TestAutomaticEscalations:
    @pytest.mark.parametrize(
        ("claims", "reason"),
        [
            (CustomerClaims(injury_reported=True), EscalationReason.INJURY_REPORTED),
            (CustomerClaims(legal_threat=True), EscalationReason.LEGAL_THREAT),
            (CustomerClaims(fraud_suspected=True), EscalationReason.FRAUD_SUSPECTED),
            (CustomerClaims(wants_human=True), EscalationReason.HUMAN_REQUESTED),
        ],
    )
    def test_escalation_wins_over_an_eligible_refund(
        self, claims: CustomerClaims, reason: EscalationReason
    ) -> None:
        d = decide(TicketCategory.DELIVERY_DELAY, claims, express(5))
        assert d.escalation == reason
        assert d.refund_amount == Decimal("0.00")


class TestOtherActions:
    def test_damaged_item_gets_a_replacement_and_no_money(self) -> None:
        claims = CustomerClaims(reports_damaged_or_wrong_item=True)
        d = decide(TicketCategory.WRONG_ITEM, claims, OrderFacts())
        assert d.action == ResolutionAction.SEND_REPLACEMENT
        assert d.refund_amount == Decimal("0.00")

    def test_general_question_gets_information(self) -> None:
        d = decide(TicketCategory.GENERAL_INQUIRY, NO_CLAIMS, OrderFacts())
        assert d.action == ResolutionAction.PROVIDE_INFORMATION

    def test_refund_request_no_rule_covers_goes_to_a_person(self) -> None:
        d = decide(TicketCategory.REFUND_REQUEST, NO_CLAIMS, OrderFacts())
        assert d.escalation == EscalationReason.POLICY_DOES_NOT_COVER


class TestDeterminism:
    def test_same_input_same_decision(self) -> None:
        args = (TicketCategory.DELIVERY_DELAY, NO_CLAIMS, express(5))
        assert decide(*args) == decide(*args)

    def test_amounts_are_decimal_rounded_to_cents(self) -> None:
        d = decide(TicketCategory.DELIVERY_DELAY, NO_CLAIMS, express(5, fee="12.999"))
        assert isinstance(d.refund_amount, Decimal)
        assert d.refund_amount == Decimal("13.00")
