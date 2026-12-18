"""
LangGraph workflow state for NovaSupport.

WorkflowState is the single source of truth for a ticket's lifecycle.
Each graph node reads from it and returns a partial update dict.
LangGraph merges updates automatically after each node completes.

State lifecycle:
  ticket fields set at intake → triage fills category/priority →
  fetch nodes fill order/shipment → policy fills sources →
  policy rules fill resolution → generate fills response →
  quality fills quality_status → complete fills final_*
"""

from __future__ import annotations

from typing import TypedDict


class WorkflowState(TypedDict, total=False):
    # ── ticket intake (set once, never mutated) ───────────────────────────────
    workflow_id: str
    ticket_id: str
    customer_id: str
    order_id: str | None
    message: str
    language: str

    # ── triage (TRIAGE_TICKET) ────────────────────────────────────────────────
    triage_category: str  # e.g. "delivery_delay"
    triage_priority: str  # "high" | "medium" | "low"
    requires_order_lookup: bool
    requires_policy_retrieval: bool
    claims: dict[str, bool]  # what the customer says (novasupport.policy.CustomerClaims)
    triage_source: str  # "llm" | "keyword_fallback"

    # ── customer context (GET_CUSTOMER) ──────────────────────────────────────
    customer_name: str
    customer_tier: str  # "gold" | "silver" | "standard"
    customer_email: str

    # ── order context (GET_ORDER + GET_SHIPMENT) ──────────────────────────────
    order_shipping_method: str  # "express" | "standard"
    order_status: str
    order_total: float
    shipping_fee: float

    shipment_status: str  # "delayed" | "in_transit" | "delivered"
    days_delayed: int
    carrier: str
    tracking_number: str

    # ── payment context (GET_PAYMENT) ────────────────────────────────────────
    verified_duplicate_amount: str | None  # Decimal as str; None = no confirmed duplicate

    # ── policy retrieval (RETRIEVE_POLICY) ───────────────────────────────────
    policy_sources: list[dict]  # [{policy_id, title, passage, relevance_score}]

    # ── resolution (novasupport.policy.decide, in the orchestrator) ──────────
    recommended_action: str  # a ResolutionAction value
    refund_amount: str  # Decimal as str, e.g. "12.99"
    resolution_notes: str
    resolution_rule: str  # the policy rule that fired

    # ── response generation (GENERATE_RESPONSE) ──────────────────────────────
    response_text: str
    response_source: str  # "llm" | "template_fallback"

    # ── quality check (QUALITY_CHECK) ────────────────────────────────────────
    quality_status: str  # "approved" | "needs_review"
    validation_passed: bool

    # ── terminal state ────────────────────────────────────────────────────────
    final_response: str
    final_action: str
    escalation_reason: str | None
    workflow_error: str | None
    completed: bool
