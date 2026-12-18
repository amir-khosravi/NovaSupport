"""
InProcessStepRunner: the workflow runs its steps by calling the handlers directly
(ADR 0008), with the same outcomes as the Kafka path: results, FAILED as an error,
transient errors retried, independent steps run concurrently.
"""

from __future__ import annotations

import asyncio

import pytest
from tenacity import wait_none

from novasupport.orchestrator.graph import WorkflowContext, build_graph
from novasupport.orchestrator.steps import InProcessStepRunner, TaskFailedError
from novasupport.streaming.schemas import AgentCommand, TaskStatus, TaskType
from novasupport.worker.registry import HandlerRegistry
from tests.unit.test_orchestrator_graph import EXPRESS_DELAY_RESPONSES, _base_state


def _registry(responses: dict[str, dict]) -> HandlerRegistry:
    registry = HandlerRegistry()
    for task_type in TaskType:
        if task_type.value not in responses:
            continue

        async def handler(cmd: AgentCommand, data: dict = responses[task_type.value]) -> dict:
            return data

        registry.register(task_type)(handler)
    return registry


def _runner(registry: HandlerRegistry, timeout: float = 5.0) -> InProcessStepRunner:
    return InProcessStepRunner(registry, timeout=timeout, retry_wait=wait_none())


async def test_the_whole_workflow_runs_in_process() -> None:
    ctx = WorkflowContext(steps=_runner(_registry(EXPRESS_DELAY_RESPONSES)))

    final = await build_graph().ainvoke(_base_state(), config={"configurable": {"ctx": ctx}})

    assert final["completed"] is True
    assert final["final_action"] == "refund_shipping_fee"
    assert final["refund_amount"] == "24.99"


async def test_a_step_that_raises_stops_the_workflow() -> None:
    registry = HandlerRegistry()

    @registry.register(TaskType.TRIAGE_TICKET)
    async def broken(cmd: AgentCommand) -> dict:
        raise ValueError("schema validation failed")

    with pytest.raises(TaskFailedError, match="triage_ticket") as raised:
        await _runner(registry).run("WF-1", "TKT-1", TaskType.TRIAGE_TICKET, {})
    assert raised.value.result.status == TaskStatus.FAILED.value
    assert "ValueError" in (raised.value.result.error or "")


async def test_transient_errors_are_retried() -> None:
    registry = HandlerRegistry()
    calls = 0

    @registry.register(TaskType.GET_ORDER)
    async def flaky(cmd: AgentCommand) -> dict:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise ConnectionError("database restarting")
        return {"found": True}

    result = await _runner(registry).run("WF-1", "TKT-1", TaskType.GET_ORDER, {})

    assert result.result == {"found": True}
    assert calls == 2


async def test_a_step_that_hangs_times_out_and_fails() -> None:
    registry = HandlerRegistry()

    @registry.register(TaskType.GET_ORDER)
    async def hangs(cmd: AgentCommand) -> dict:
        await asyncio.sleep(10)
        return {}

    with pytest.raises(TaskFailedError, match="TimeoutError"):
        await _runner(registry, timeout=0.01).run("WF-1", "TKT-1", TaskType.GET_ORDER, {})


async def test_independent_steps_run_concurrently() -> None:
    registry = HandlerRegistry()
    started: set[str] = set()
    all_started = asyncio.Event()
    lookups = (TaskType.GET_ORDER, TaskType.GET_SHIPMENT, TaskType.GET_CUSTOMER)

    for task_type in lookups:

        async def lookup(cmd: AgentCommand) -> dict:
            started.add(cmd.task_type)
            if len(started) == len(lookups):
                all_started.set()
            # Finishes only once every lookup has started, so a sequential run would hang.
            await asyncio.wait_for(all_started.wait(), timeout=1.0)
            return {"task": cmd.task_type}

        registry.register(task_type)(lookup)

    results = await _runner(registry).run_many("WF-1", "TKT-1", [(t, {}) for t in lookups])

    assert [r.result["task"] for r in results] == [t.value for t in lookups]


def test_a_context_needs_a_way_to_run_steps() -> None:
    with pytest.raises(ValueError, match="step runner"):
        WorkflowContext()
