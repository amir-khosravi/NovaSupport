"""The `failed` terminal state, for a workflow that raised or timed out."""

from __future__ import annotations

from typing import Any

from novasupport.observability.metrics import inc_workflows_failed
from novasupport.orchestrator.step_events import emit_step
from novasupport.persistence.workflow_repository import WorkflowRecord, WorkflowRepository
from novasupport.streaming.schemas import TicketCreatedEvent

FAILED_CUSTOMER_MESSAGE = (
    "We could not finish processing your request automatically. "
    "A member of our support team will review it and contact you within 24 hours."
)


async def record_workflow_failure(
    repo: WorkflowRepository | None,
    redis: Any,
    ticket: TicketCreatedEvent,
    exc: BaseException,
) -> None:
    """Save status=failed so the support team sees the ticket, and tell the browser."""
    inc_workflows_failed()
    if repo is not None:
        await repo.save(
            WorkflowRecord(
                workflow_id=ticket.workflow_id,
                ticket_id=ticket.ticket_id,
                customer_id=ticket.customer_id,
                order_id=ticket.order_id,
                status="failed",
                final_response=FAILED_CUSTOMER_MESSAGE,
                escalation_reason=f"{type(exc).__name__}: {exc}",
            )
        )
    await emit_step(
        redis,
        ticket.workflow_id,
        "failed",
        "Handed to the support team",
        {"reason": "processing_error", "final_response": FAILED_CUSTOMER_MESSAGE},
        done=True,
    )
