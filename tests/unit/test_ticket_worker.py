"""
TicketWorker (ADR 0008): the whole workflow runs in one process, its state is
checkpointed after every step, and a redelivered ticket resumes instead of restarting.
"""

from __future__ import annotations

import asyncio
from collections import Counter
from unittest.mock import AsyncMock

import pytest
from langgraph.checkpoint.memory import InMemorySaver
from tenacity import wait_none

from novasupport.orchestrator.graph import build_graph
from novasupport.orchestrator.steps import InProcessStepRunner
from novasupport.streaming.schemas import (
    AgentCommand,
    TaskType,
    TicketCompletedEvent,
    TicketCreatedEvent,
    TicketEscalatedEvent,
    new_id,
)
from novasupport.ticket_worker.service import TicketWorker
from novasupport.worker.registry import HandlerRegistry
from tests.unit.test_orchestrator_graph import EXPRESS_DELAY_RESPONSES


class Crash(BaseException):
    """Stands in for the process dying: not an Exception, so nothing catches it."""


def _ticket() -> TicketCreatedEvent:
    return TicketCreatedEvent(
        workflow_id=new_id(),
        ticket_id="TKT-1",
        customer_id="C-0001",
        order_id="ORD-0001",
        message="My express delivery is 5 days late.",
        language="en",
    )


def _registry(
    calls: Counter,
    crash_on: str | None = None,
    fail_on: str | None = None,
    responses: dict | None = None,
):
    responses = responses or EXPRESS_DELAY_RESPONSES
    registry = HandlerRegistry()
    for task_type in TaskType:
        if task_type.value not in responses:
            continue

        async def handler(cmd: AgentCommand, data=responses[task_type.value]):
            calls[cmd.task_type] += 1
            if cmd.task_type == crash_on:
                raise Crash()
            if cmd.task_type == fail_on:
                raise ValueError("bad step")
            return data

        registry.register(task_type)(handler)
    return registry


def _worker(saver, registry, repo=None, producer=None) -> TicketWorker:
    return TicketWorker(
        graph=build_graph(checkpointer=saver),
        steps=InProcessStepRunner(registry, timeout=5.0, retry_wait=wait_none()),
        repo=repo,
        producer=producer,
    )


class FakeProducer:
    def __init__(self) -> None:
        self.sent: list[tuple[str, object]] = []

    async def send(self, topic: str, event: object, key: str | None = None) -> None:
        self.sent.append((topic, event))


async def test_a_ticket_runs_to_a_terminal_state() -> None:
    calls: Counter = Counter()
    final = await _worker(InMemorySaver(), _registry(calls)).handle_ticket(_ticket())

    assert final["completed"] is True
    assert final["final_action"] == "refund_shipping_fee"


async def test_a_redelivered_ticket_resumes_from_the_last_finished_step() -> None:
    saver = InMemorySaver()
    ticket = _ticket()
    calls: Counter = Counter()

    # The first worker dies while searching the policy...
    with pytest.raises(Crash):
        await _worker(saver, _registry(calls, crash_on="retrieve_policy")).handle_ticket(ticket)
    assert calls["triage_ticket"] == 1

    # ...and the worker that receives the redelivered message picks up from there.
    final = await _worker(saver, _registry(calls)).handle_ticket(ticket)

    assert final["completed"] is True
    assert calls["triage_ticket"] == 1, "finished steps must not run again"
    assert calls["get_order"] == 1
    assert calls["retrieve_policy"] == 2


async def test_a_finished_ticket_is_not_run_again() -> None:
    saver = InMemorySaver()
    ticket = _ticket()
    calls: Counter = Counter()
    await _worker(saver, _registry(calls)).handle_ticket(ticket)

    again = await _worker(saver, _registry(calls)).handle_ticket(ticket)

    assert again["completed"] is True
    assert calls["triage_ticket"] == 1


async def test_a_failing_step_ends_the_ticket_as_failed() -> None:
    repo = AsyncMock()
    calls: Counter = Counter()
    ticket = _ticket()

    final = await _worker(
        InMemorySaver(), _registry(calls, fail_on="get_order"), repo
    ).handle_ticket(ticket)

    assert final == {}
    saved = repo.save.await_args.args[0]
    assert saved.status == "failed"
    assert saved.workflow_id == ticket.workflow_id


async def test_tickets_run_concurrently_on_one_worker() -> None:
    calls: Counter = Counter()
    worker = _worker(InMemorySaver(), _registry(calls))

    finals = await asyncio.gather(*(worker.handle_ticket(_ticket()) for _ in range(3)))

    assert all(f["completed"] for f in finals)
    assert calls["triage_ticket"] == 3


def test_the_worker_needs_a_checkpointer() -> None:
    with pytest.raises(ValueError, match="checkpointer"):
        TicketWorker(graph=build_graph(), steps=AsyncMock(), repo=None)


async def test_a_completed_ticket_is_published_on_ticket_completed() -> None:
    producer = FakeProducer()
    ticket = _ticket()

    await _worker(InMemorySaver(), _registry(Counter()), producer=producer).handle_ticket(ticket)

    [(topic, event)] = producer.sent
    assert topic == "ticket.completed"
    assert isinstance(event, TicketCompletedEvent)
    assert event.workflow_id == ticket.workflow_id
    assert event.resolution["action"] == "refund_shipping_fee"
    assert event.resolution["refund_amount"] == "24.99"
    assert event.sources and event.sources[0].source == "express_delivery_policy"


async def test_an_escalated_ticket_is_published_on_ticket_escalated() -> None:
    producer = FakeProducer()
    not_found = {**EXPRESS_DELAY_RESPONSES, "get_order": {"found": False}}

    await _worker(
        InMemorySaver(), _registry(Counter(), responses=not_found), producer=producer
    ).handle_ticket(_ticket())

    [(topic, event)] = producer.sent
    assert topic == "ticket.escalated"
    assert isinstance(event, TicketEscalatedEvent)
    assert event.escalation_reason


async def test_a_failed_ticket_is_handed_to_a_person() -> None:
    producer = FakeProducer()

    await _worker(
        InMemorySaver(), _registry(Counter(), fail_on="get_order"), AsyncMock(), producer
    ).handle_ticket(_ticket())

    [(topic, event)] = producer.sent
    assert topic == "ticket.escalated"
    assert event.escalation_reason == "failed: TaskFailedError"


async def test_a_redelivered_finished_ticket_publishes_its_outcome_again() -> None:
    saver = InMemorySaver()
    ticket = _ticket()
    producer = FakeProducer()
    await _worker(saver, _registry(Counter()), producer=producer).handle_ticket(ticket)

    await _worker(saver, _registry(Counter()), producer=producer).handle_ticket(ticket)

    assert [topic for topic, _ in producer.sent] == ["ticket.completed", "ticket.completed"]
