"""
Unit tests for Phase 10 LLM agent handlers.

All Claude API calls are mocked — no network required.
Tests verify:
  - LLM output is correctly mapped to the handler contract
  - Mock fallback activates when LLM raises (no API key, timeout, etc.)
  - Field constraints are preserved (category, priority, action values)
"""

from __future__ import annotations

from unittest.mock import AsyncMock, patch

import pytest

from novasupport.agents.triage import TriageResult
from novasupport.streaming.schemas import AgentCommand, TaskType, new_id
from novasupport.worker.handlers import registry as default_registry

NO_CLAIMS = {
    "wants_human": False,
    "legal_threat": False,
    "injury_reported": False,
    "fraud_suspected": False,
    "reports_duplicate_charge": False,
    "reports_damaged_or_wrong_item": False,
    "wants_cancellation": False,
}


def _cmd(task_type: TaskType, payload: dict | None = None) -> AgentCommand:
    return AgentCommand(
        workflow_id=new_id(),
        ticket_id="TKT-LLM-001",
        task_type=task_type,
        payload=payload or {},
        correlation_id=new_id(),
    )


# ── TRIAGE_TICKET ─────────────────────────────────────────────────────────────


class TestTriageHandler:
    async def test_llm_result_mapped_correctly(self):
        llm_output = TriageResult(
            category="delivery_delay",
            priority="high",
            requires_order_lookup=True,
            requires_policy_retrieval=True,
            language="en",
            **NO_CLAIMS,
        )
        with patch("novasupport.agents.triage.triage_ticket", new_callable=AsyncMock) as mock_fn:
            mock_fn.return_value = llm_output

            result = await default_registry.dispatch(
                _cmd(TaskType.TRIAGE_TICKET, {"message": "My express order is 5 days late"})
            )

        assert result["category"] == "delivery_delay"
        assert result["priority"] == "high"
        assert result["requires_order_lookup"] is True
        assert result["requires_policy_retrieval"] is True
        assert result["language"] == "en"
        assert result["source"] == "llm"
        mock_fn.assert_called_once()

    async def test_general_inquiry_low_priority(self):
        llm_output = TriageResult(
            category="general_inquiry",
            priority="low",
            requires_order_lookup=False,
            requires_policy_retrieval=False,
            language="en",
            **NO_CLAIMS,
        )
        with patch("novasupport.agents.triage.triage_ticket", new_callable=AsyncMock) as mock_fn:
            mock_fn.return_value = llm_output

            result = await default_registry.dispatch(
                _cmd(TaskType.TRIAGE_TICKET, {"message": "What are your store hours?"})
            )

        assert result["category"] == "general_inquiry"
        assert result["priority"] == "low"
        assert result["requires_order_lookup"] is False

    async def test_keyword_fallback_on_llm_error(self):
        with patch("novasupport.agents.triage.triage_ticket", new_callable=AsyncMock) as mock_fn:
            mock_fn.side_effect = ValueError("ANTHROPIC_API_KEY not configured")

            result = await default_registry.dispatch(
                _cmd(
                    TaskType.TRIAGE_TICKET,
                    {
                        "message": "My express delivery is 5 days late, please help!",
                        "language": "en",
                    },
                )
            )

        # keyword fallback should still classify correctly
        assert result["category"] == "delivery_delay"
        assert result["priority"] == "high"
        assert result["requires_order_lookup"] is True
        assert result["source"] == "keyword_fallback"

    async def test_keyword_fallback_refund_request(self):
        with patch("novasupport.agents.triage.triage_ticket", new_callable=AsyncMock) as mock_fn:
            mock_fn.side_effect = RuntimeError("API unavailable")

            result = await default_registry.dispatch(
                _cmd(TaskType.TRIAGE_TICKET, {"message": "I want a refund for order #123"})
            )

        assert result["category"] == "refund_request"

    async def test_keyword_fallback_general_inquiry(self):
        with patch("novasupport.agents.triage.triage_ticket", new_callable=AsyncMock) as mock_fn:
            mock_fn.side_effect = RuntimeError("API unavailable")

            result = await default_registry.dispatch(
                _cmd(TaskType.TRIAGE_TICKET, {"message": "How do I update my account email?"})
            )

        assert result["category"] == "general_inquiry"
        assert result["priority"] == "low"


# ── Claim extraction ──────────────────────────────────────────────────────────


class TestTriageClaims:
    async def test_llm_claims_are_returned(self):
        llm_output = TriageResult(
            category="billing_issue",
            priority="high",
            requires_order_lookup=True,
            requires_policy_retrieval=True,
            language="en",
            **{**NO_CLAIMS, "reports_duplicate_charge": True, "wants_human": True},
        )
        with patch("novasupport.agents.triage.triage_ticket", new_callable=AsyncMock) as mock_fn:
            mock_fn.return_value = llm_output
            result = await default_registry.dispatch(
                _cmd(TaskType.TRIAGE_TICKET, {"message": "Charged twice. Get me a human."})
            )
        assert result["claims"] == {
            **NO_CLAIMS,
            "reports_duplicate_charge": True,
            "wants_human": True,
        }

    @pytest.mark.parametrize(
        ("message", "claim"),
        [
            ("I was charged twice for this order", "reports_duplicate_charge"),
            ("The vase arrived broken", "reports_damaged_or_wrong_item"),
            ("Please cancel my order", "wants_cancellation"),
            ("I want to talk to a real person", "wants_human"),
            ("My lawyer will hear about this", "legal_threat"),
            ("The kettle burned my hand, I was injured", "injury_reported"),
            ("There is an unauthorized charge on my card", "fraud_suspected"),
        ],
    )
    async def test_keyword_fallback_extracts_claims(self, message: str, claim: str):
        with patch("novasupport.agents.triage.triage_ticket", new_callable=AsyncMock) as mock_fn:
            mock_fn.side_effect = RuntimeError("API unavailable")
            result = await default_registry.dispatch(
                _cmd(TaskType.TRIAGE_TICKET, {"message": message})
            )
        assert result["claims"][claim] is True

    async def test_claims_cover_every_policy_claim(self):
        import dataclasses

        from novasupport.policy import CustomerClaims

        names = {f.name for f in dataclasses.fields(CustomerClaims)}
        assert names == set(NO_CLAIMS)
        assert names <= set(TriageResult.model_fields)


# ── QUALITY_CHECK ─────────────────────────────────────────────────────────────


class TestQualityGate:
    async def _check(self, payload: dict) -> dict:
        return await default_registry.dispatch(_cmd(TaskType.QUALITY_CHECK, payload))

    async def test_reply_stating_the_refund_passes(self):
        result = await self._check(
            {
                "recommended_action": "refund_shipping_fee",
                "refund_amount": "12.99",
                "response_text": "We are refunding $12.99 CAD within 5 business days.",
            }
        )
        assert result["validation_passed"] is True

    async def test_reply_with_wrong_amount_fails(self):
        result = await self._check(
            {
                "recommended_action": "refund_shipping_fee",
                "refund_amount": "12.99",
                "response_text": "We are refunding $24.99 CAD within 5 business days.",
            }
        )
        assert result["validation_passed"] is False
        assert "12.99" in result["notes"]

    async def test_empty_reply_fails(self):
        result = await self._check(
            {"recommended_action": "provide_information", "refund_amount": "0", "response_text": ""}
        )
        assert result["validation_passed"] is False

    async def test_reply_without_money_passes(self):
        result = await self._check(
            {
                "recommended_action": "send_replacement",
                "refund_amount": "0.00",
                "response_text": "A replacement ships within 3-5 business days.",
            }
        )
        assert result["validation_passed"] is True


# ── GENERATE_RESPONSE ─────────────────────────────────────────────────────────


class TestGenerateResponseHandler:
    async def test_llm_response_text_returned(self):
        llm_text = (
            "Dear Alex, we sincerely apologise for the delay with ORD-0001. "
            "Your $24.99 CAD shipping refund has been initiated — "
            "please allow 5 business days for processing."
        )
        with patch(
            "novasupport.agents.responder.generate_response", new_callable=AsyncMock
        ) as mock_fn:
            mock_fn.return_value = llm_text

            result = await default_registry.dispatch(
                _cmd(
                    TaskType.GENERATE_RESPONSE,
                    {
                        "order_id": "ORD-0001",
                        "recommended_action": "refund_shipping_fee",
                        "days_delayed": 5,
                        "shipping_fee": 24.99,
                        "shipping_method": "express",
                        "refund_amount": 24.99,
                        "customer_name": "Alex",
                        "resolution_notes": "Delay exceeds threshold.",
                    },
                )
            )

        assert result["response_text"] == llm_text
        assert "refund" in result["response_text"].lower()
        assert result["recommended_action"] == "refund_shipping_fee"
        assert result["source"] == "llm"

    async def test_reply_gets_the_question_and_the_policy_passages(self):
        """The reply must answer what the customer asked, from the retrieved policy."""
        with patch(
            "novasupport.agents.responder.generate_response", new_callable=AsyncMock
        ) as mock_fn:
            mock_fn.return_value = "Returns are accepted within 30 days of delivery."
            await default_registry.dispatch(
                _cmd(
                    TaskType.GENERATE_RESPONSE,
                    {
                        "recommended_action": "provide_information",
                        "message": "What is your return policy?",
                        "policy_sources": [
                            {"policy_id": "return_policy", "passage": "Returns within 30  days."},
                            {"policy_id": "faq", "passage": ""},
                        ],
                    },
                )
            )

        kwargs = mock_fn.call_args.kwargs
        assert kwargs["customer_message"] == "What is your return policy?"
        assert kwargs["policy_context"] == "[1] (return_policy) Returns within 30 days."

    async def test_template_fallback_on_llm_error(self):
        with patch(
            "novasupport.agents.responder.generate_response", new_callable=AsyncMock
        ) as mock_fn:
            mock_fn.side_effect = ValueError("ANTHROPIC_API_KEY not configured")

            result = await default_registry.dispatch(
                _cmd(
                    TaskType.GENERATE_RESPONSE,
                    {
                        "order_id": "ORD-0001",
                        "recommended_action": "refund_shipping_fee",
                        "days_delayed": 5,
                        "shipping_fee": 24.99,
                        "shipping_method": "express",
                        "refund_amount": 24.99,
                        "customer_name": "Alex",
                    },
                )
            )

        assert "refund" in result["response_text"].lower()
        assert "ORD-0001" in result["response_text"]
        assert result["source"] == "template_fallback"

    async def test_template_fallback_follow_up(self):
        with patch(
            "novasupport.agents.responder.generate_response", new_callable=AsyncMock
        ) as mock_fn:
            mock_fn.side_effect = RuntimeError("API down")

            result = await default_registry.dispatch(
                _cmd(
                    TaskType.GENERATE_RESPONSE,
                    {
                        "order_id": "ORD-0002",
                        "recommended_action": "follow_up",
                        "days_delayed": 1,
                        "refund_amount": 0.0,
                    },
                )
            )

        assert "ORD-0002" in result["response_text"]
        assert result["recommended_action"] == "follow_up"
