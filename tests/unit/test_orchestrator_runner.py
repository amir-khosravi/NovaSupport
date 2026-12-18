"""OrchestratorRunner: workflow context wiring and terminal failure handling."""

from __future__ import annotations

from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest

from novasupport.orchestrator import failure as failure_module
from novasupport.orchestrator import runner as runner_module
from novasupport.orchestrator.runner import OrchestratorRunner
from novasupport.streaming.schemas import TicketCreatedEvent


def _ticket() -> TicketCreatedEvent:
    return TicketCreatedEvent(
        ticket_id="TKT-1",
        customer_id="C-0001",
        order_id="ORD-0001",
        message="Where is my order?",
    )


def _runner(repo: Any) -> OrchestratorRunner:
    r = OrchestratorRunner(repo=repo)
    r._producer = MagicMock()
    r._result_bus = MagicMock()
    r._redis = None
    return r


class _CapturingWorkflow:
    def __init__(self, exc: Exception | None = None) -> None:
        self.config: dict | None = None
        self._exc = exc

    async def ainvoke(self, state: dict, config: dict) -> dict:
        self.config = config
        if self._exc is not None:
            raise self._exc
        return {"final_action": "provide_information"}


async def test_workflow_context_receives_repository(monkeypatch: pytest.MonkeyPatch) -> None:
    repo = MagicMock()
    repo.save = AsyncMock()
    wf = _CapturingWorkflow()
    monkeypatch.setattr(runner_module, "workflow", wf)

    await _runner(repo)._run_workflow(_ticket())

    assert wf.config is not None
    assert wf.config["configurable"]["ctx"].repo is repo


async def test_crashed_workflow_is_saved_as_failed_and_announced(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = MagicMock()
    repo.save = AsyncMock()
    emitted: list[dict] = []

    async def fake_emit(
        redis: Any, wf_id: str, step: str, label: str, data: dict, *, done: bool = False
    ) -> None:
        emitted.append({"step": step, "done": done, "data": data})

    monkeypatch.setattr(runner_module, "workflow", _CapturingWorkflow(TimeoutError("no result")))
    monkeypatch.setattr(failure_module, "emit_step", fake_emit)
    ticket = _ticket()

    await _runner(repo)._run_workflow(ticket)

    saved = repo.save.await_args.args[0]
    assert saved.workflow_id == ticket.workflow_id
    assert saved.status == "failed"
    assert saved.escalation_reason and "TimeoutError" in saved.escalation_reason
    assert emitted == [
        {"step": "failed", "done": True, "data": emitted[0]["data"]},
    ]
    assert emitted[0]["data"]["final_response"]


async def test_start_refuses_to_run_without_database(monkeypatch: pytest.MonkeyPatch) -> None:
    disconnected = MagicMock()
    disconnected.is_connected = False
    monkeypatch.setattr(
        runner_module.WorkflowRepository, "from_settings", AsyncMock(return_value=disconnected)
    )
    with pytest.raises(RuntimeError, match="PostgreSQL"):
        await OrchestratorRunner()._connect_repository()
