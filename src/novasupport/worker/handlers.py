"""
Task handlers for the workflow steps.

GET_CUSTOMER / GET_ORDER / GET_PAYMENT / GET_SHIPMENT call the operational-data
MCP server, and RETRIEVE_POLICY queries Qdrant. They never return mock data:
an unreachable dependency raises ConnectionError (retried by the step runner), and a
missing record is reported as found=False so the workflow escalates.

TaskType values (from src/novasupport/streaming/schemas.py):
  TRIAGE_TICKET, GET_CUSTOMER, GET_ORDER, GET_PAYMENT,
  GET_SHIPMENT, RETRIEVE_POLICY,
  GENERATE_RESPONSE, QUALITY_CHECK

The resolution itself (action and refund amount) is decided in the workflow
by novasupport.policy.decide(), not by a handler.
"""

from __future__ import annotations

import asyncio
import dataclasses
import logging
from decimal import Decimal

from novasupport.policy import CustomerClaims
from novasupport.streaming.schemas import AgentCommand, TaskType, TicketCategory
from novasupport.worker.registry import HandlerRegistry

logger = logging.getLogger(__name__)

# Module-level registry — used by the ticket worker and the evaluation runner
registry = HandlerRegistry()


# ── helpers ──────────────────────────────────────────────────────────────────


async def _think(seconds: float = 0.15) -> None:
    """Simulate async processing time."""
    await asyncio.sleep(seconds)


# ── handlers ─────────────────────────────────────────────────────────────────


@registry.register(TaskType.TRIAGE_TICKET)
async def handle_triage(cmd: AgentCommand) -> dict:
    """
    Classify the ticket using Claude (Phase 10).
    Falls back to keyword matching when the API key is absent.
    """
    from novasupport.agents.triage import triage_ticket

    message: str = cmd.payload.get("message", "")
    try:
        result = await triage_ticket(message)
        logger.info(
            "Triage (LLM) ticket=%s category=%s priority=%s",
            cmd.ticket_id,
            result.category,
            result.priority,
        )
        return {
            "category": TicketCategory(result.category).value,
            "priority": result.priority,
            "requires_order_lookup": result.requires_order_lookup,
            "requires_policy_retrieval": result.requires_policy_retrieval,
            "language": result.language,
            "claims": {name: bool(getattr(result, name)) for name in CLAIM_FIELDS},
            "source": "llm",
        }
    except Exception as exc:
        logger.warning("LLM unavailable for TRIAGE (%s) — keyword fallback", exc)

    # ── keyword fallback ──────────────────────────────────────────────────────
    await _think(0.1)
    msg = message.lower()
    if any(kw in msg for kw in ("express", "delayed", "late", "delay", "missing", "lost")):
        category, priority, req_order, req_policy = "delivery_delay", "high", True, True
    elif any(kw in msg for kw in ("refund", "return", "money back", "cancel")):
        category, priority, req_order, req_policy = "refund_request", "high", True, True
    elif any(kw in msg for kw in ("wrong item", "incorrect", "wrong product", "damaged")):
        category, priority, req_order, req_policy = "wrong_item", "medium", True, False
    elif any(kw in msg for kw in ("duplicate", "charged twice", "double charge", "billing")):
        category, priority, req_order, req_policy = "billing_issue", "high", True, True
    else:
        category, priority, req_order, req_policy = "general_inquiry", "low", False, False

    logger.info(
        "Triage (keyword) ticket=%s category=%s priority=%s",
        cmd.ticket_id,
        category,
        priority,
    )
    return {
        "category": category,
        "priority": priority,
        "requires_order_lookup": req_order,
        "requires_policy_retrieval": req_policy,
        "language": cmd.payload.get("language", "en"),
        "claims": _keyword_claims(msg),
        "source": "keyword_fallback",
    }


CLAIM_FIELDS = tuple(f.name for f in dataclasses.fields(CustomerClaims))

_CLAIM_KEYWORDS: dict[str, tuple[str, ...]] = {
    "wants_human": ("human", "real person", "speak to someone", "talk to someone", "agent"),
    "legal_threat": ("lawyer", "lawsuit", "legal action", "sue "),
    "injury_reported": ("injur", "hurt", "burn", "cut myself"),
    "fraud_suspected": ("fraud", "unauthorized", "unauthorised", "didn't make", "hacked"),
    "reports_duplicate_charge": ("charged twice", "double charge", "duplicate", "twice"),
    "reports_damaged_or_wrong_item": ("damaged", "broken", "wrong item", "wrong product"),
    "wants_cancellation": ("cancel",),
}


def _keyword_claims(msg: str) -> dict[str, bool]:
    """Claims for the keyword fallback (no API key). Lower recall than the LLM, same shape."""
    return {name: any(kw in msg for kw in kws) for name, kws in _CLAIM_KEYWORDS.items()}


async def _lookup(method: str, key: str) -> dict:
    """
    Call one operational-data MCP tool.

    Returns the tool's dict. A dict with "error" means the record does not exist.
    Raises ConnectionError when the server cannot be reached, so the worker's
    retry policy applies; there is deliberately no mock fallback.
    """
    from novasupport.mcp_servers.client import OperationalDataClient

    try:
        return await getattr(OperationalDataClient(), method)(key)
    except Exception as exc:
        raise ConnectionError(f"operational-data MCP call {method} failed: {exc}") from exc


def _not_found(r: dict, **ids: str) -> dict:
    return {
        "found": False,
        "error": r.get("error", "not found"),
        "data_source": "postgresql",
        **ids,
    }


@registry.register(TaskType.GET_CUSTOMER)
async def handle_get_customer(cmd: AgentCommand) -> dict:
    """Retrieve a customer profile via the operational-data MCP server."""
    customer_id = cmd.payload.get("customer_id", "")
    r = await _lookup("get_customer", customer_id)
    if "error" in r:
        return _not_found(r, customer_id=customer_id)
    return {
        "found": True,
        "customer_id": r.get("customer_id", customer_id),
        # graph reads "name" and "tier" — map from DB column names
        "name": r.get("full_name", r.get("name", "")),
        "full_name": r.get("full_name", ""),
        "email": r.get("email", ""),
        "tier": r.get("account_status", r.get("tier", "standard")),
        "account_status": r.get("account_status", "active"),
        "preferred_language": r.get("preferred_language", "en"),
        "risk_flag": r.get("risk_flag", False),
        "data_source": r.get("data_source", "mcp"),
    }


@registry.register(TaskType.GET_ORDER)
async def handle_get_order(cmd: AgentCommand) -> dict:
    """Retrieve order details via the operational-data MCP server."""
    order_id = cmd.payload.get("order_id", "")
    r = await _lookup("get_order", order_id)
    if "error" in r:
        return _not_found(r, order_id=order_id)
    return {
        "found": True,
        "order_id": r.get("order_id", order_id),
        # The order's owner, from the database — the workflow checks it
        # against the ticket's customer. Never taken from the request.
        "customer_id": r.get("customer_id"),
        "shipping_method": r.get("shipping_method", "standard"),
        "order_status": r.get("order_status", "unknown"),
        # DB uses total_amount; graph reads order_total
        "order_total": float(r.get("total_amount", r.get("order_total", 0.0))),
        "shipping_fee": float(r.get("shipping_fee", 0.0)),
        "currency": r.get("currency", "USD"),
        "items": r.get("items", []),
        "data_source": r.get("data_source", "mcp"),
    }


@registry.register(TaskType.GET_PAYMENT)
async def handle_get_payment(cmd: AgentCommand) -> dict:
    """Retrieve payment details via the operational-data MCP server."""
    order_id = cmd.payload.get("order_id", "")
    r = await _lookup("get_payment", order_id)
    if "error" in r:
        return _not_found(r, order_id=order_id)
    return {
        "found": True,
        "order_id": r.get("order_id", order_id),
        "payment_status": r.get("payment_status", "unknown"),
        # DB uses payment_amount; keep amount_charged alias for compatibility
        "amount_charged": float(r.get("payment_amount", r.get("amount_charged", 0.0))),
        "shipping_fee": float(r.get("shipping_fee", 0.0)),
        "currency": r.get("currency", "USD"),
        "payment_method": r.get("payment_method", "unknown"),
        "duplicate_charge": r.get("duplicate_charge", False),
        "refund_status": r.get("refund_status", "none"),
        "data_source": r.get("data_source", "mcp"),
    }


@registry.register(TaskType.GET_SHIPMENT)
async def handle_get_shipment(cmd: AgentCommand) -> dict:
    """Retrieve shipment tracking via the operational-data MCP server."""
    order_id = cmd.payload.get("order_id", "")
    r = await _lookup("get_shipment", order_id)
    if "error" in r:
        return _not_found(r, order_id=order_id)
    return {
        "found": True,
        "order_id": r.get("order_id", order_id),
        "shipment_status": r.get("shipment_status", "unknown"),
        "carrier": r.get("carrier", "Unknown"),
        "tracking_number": r.get("tracking_number", ""),
        "days_delayed": int(r.get("days_delayed", 0)),
        "last_scan_location": r.get("last_location", r.get("last_scan_location", "")),
        "estimated_delivery": r.get("estimated_delivery_date", ""),
        "actual_delivery": r.get("delivered_at"),
        "data_source": r.get("data_source", "mcp"),
    }


@registry.register(TaskType.RETRIEVE_POLICY)
async def handle_retrieve_policy(cmd: AgentCommand) -> dict:
    """
    Retrieve the policy passages for the ticket via semantic search (Qdrant RAG),
    using the customer's message and the ticket's category.
    """
    from novasupport.rag.retriever import PolicyRetriever

    category = cmd.payload.get("category", "general_inquiry")
    shipping_method = cmd.payload.get("shipping_method", "standard")
    message = cmd.payload.get("message", "")

    try:
        retriever = PolicyRetriever()
        sources = await asyncio.get_running_loop().run_in_executor(
            None,
            lambda: retriever.retrieve(
                category, shipping_method=shipping_method, message=message, top_k=3
            ),
        )
    except Exception as exc:
        # No canned policy text: retry, then fail the ticket visibly.
        raise ConnectionError(f"policy retrieval failed: {exc}") from exc
    retrieval_method = "qdrant_semantic"

    logger.info(
        "Policy retrieved category=%s shipping=%s sources=%d method=%s",
        category,
        shipping_method,
        len(sources),
        retrieval_method,
    )
    return {
        "category": category,
        "sources": sources,
        "retrieval_method": retrieval_method,
    }


_MAX_POLICY_PASSAGES = 3


def _policy_context(sources: list[dict]) -> str:
    """The retrieved policy passages as numbered lines for the reply prompt."""
    lines = []
    for i, src in enumerate(sources[:_MAX_POLICY_PASSAGES], start=1):
        passage = " ".join(str(src.get("passage", "")).split())
        if passage:
            lines.append(f"[{i}] ({src.get('policy_id', 'policy')}) {passage}")
    return "\n".join(lines)


@registry.register(TaskType.GENERATE_RESPONSE)
async def handle_generate_response(cmd: AgentCommand) -> dict:
    """
    Draft customer-facing response using Claude (Phase 10).
    Falls back to template strings when the API key is absent.
    """
    from novasupport.agents.responder import generate_response

    ctx = cmd.payload
    order_id = ctx.get("order_id", "your order")
    days_delayed = ctx.get("days_delayed", 0)
    refund_amount = Decimal(str(ctx.get("refund_amount", "0") or "0"))
    action = ctx.get("recommended_action", "follow_up")
    customer_name = ctx.get("customer_name", "")
    resolution_notes = ctx.get("resolution_notes", "")
    category = ctx.get("category", "general_inquiry")
    customer_message = ctx.get("message", "")
    policy_context = _policy_context(ctx.get("policy_sources") or [])

    source = "llm"
    try:
        response_text = await generate_response(
            customer_name=customer_name,
            order_id=order_id,
            recommended_action=action,
            refund_amount=refund_amount,
            resolution_notes=resolution_notes,
            category=category,
            customer_message=customer_message,
            policy_context=policy_context,
        )
        logger.info("Response (LLM) ticket=%s action=%s", cmd.ticket_id, action)
    except Exception as exc:
        logger.warning("LLM unavailable for GENERATE_RESPONSE (%s) — template fallback", exc)
        source = "template_fallback"
        await _think(0.3)
        if action == "refund_shipping_fee":
            response_text = (
                f"We sincerely apologise for the delay with {order_id}. "
                f"Your express delivery is {days_delayed} business days late, "
                f"which exceeds our guaranteed window. "
                f"We are processing a full refund of ${refund_amount:.2f} CAD — "
                f"please allow 5 business days. Thank you for your patience."
            )
        elif action == "reverse_duplicate_charge":
            response_text = (
                f"We sincerely apologise for the billing error on {order_id}. "
                f"We have initiated a reversal of the duplicate charge of ${refund_amount:.2f} CAD — "
                f"please allow 3–5 business days for it to appear on your statement."
            )
        elif action == "full_refund":
            response_text = (
                f"We are sorry that {order_id} has still not arrived. "
                f"As requested, we have cancelled the order and are refunding ${refund_amount:.2f} CAD "
                f"to your original payment method — please allow 5 business days."
            )
        elif action == "send_replacement":
            response_text = (
                f"We are sorry to hear about the issue with your order {order_id}. "
                f"A replacement has been arranged and will be dispatched within 3–5 business days. "
                f"You will receive a shipping confirmation by email shortly."
            )
        elif action == "provide_information":
            info = resolution_notes or "our standard policies apply"
            response_text = (
                f"Thank you for reaching out about {order_id}. "
                f"{info} "
                f"Please don't hesitate to contact us if you have any further questions."
            )
        else:
            response_text = (
                f"Thank you for contacting NovaSupport regarding {order_id}. "
                f"We are reviewing your request and a specialist will follow up with you shortly."
            )

    return {
        "response_text": response_text,
        "recommended_action": action,
        "refund_amount": str(refund_amount),
        "currency": "CAD",
        "source": source,
    }


@registry.register(TaskType.QUALITY_CHECK)
async def handle_quality_check(cmd: AgentCommand) -> dict:
    """
    Check the drafted reply against the decision before it reaches the customer.

    The decision itself is deterministic (novasupport.policy), so this gate checks
    the reply: it must exist, and when money moves it must state the exact amount.
    """
    action = cmd.payload.get("recommended_action", "follow_up")
    response_text: str = cmd.payload.get("response_text", "") or ""
    refund = Decimal(str(cmd.payload.get("refund_amount", "0") or "0"))

    problems: list[str] = []
    if not response_text.strip():
        problems.append("empty reply")
    if refund > 0 and f"{refund:.2f}" not in response_text:
        problems.append(f"reply does not state the refund amount {refund:.2f}")

    passed = not problems
    return {
        "quality_status": "approved" if passed else "needs_review",
        "validation_passed": passed,
        "action_validated": action,
        "reviewer": "auto_validator",
        "notes": "Reply matches the decision." if passed else "; ".join(problems),
    }
