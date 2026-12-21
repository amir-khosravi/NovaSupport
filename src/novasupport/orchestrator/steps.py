"""
How a workflow step is executed.

The graph nodes decide *what* to run; a StepRunner runs it. InProcessStepRunner calls the
handler registry directly, in the ticket worker's own process (ADR 0008). It retries
transient errors, applies a per-step timeout, and raises TaskFailedError when a step
fails, so the graph never continues on defaults.

StepRunner is a protocol so tests can run the graph with a scripted runner.
"""

from __future__ import annotations

import asyncio
import logging
import time
from typing import Protocol

from tenacity import AsyncRetrying, retry_if_exception_type, stop_after_attempt
from tenacity.wait import wait_base, wait_exponential

from novasupport.config.settings import settings
from novasupport.observability.metrics import inc_worker_retries, record_task_duration
from novasupport.streaming.schemas import AgentCommand, AgentResult, TaskStatus, TaskType, new_id
from novasupport.worker.registry import HandlerRegistry

logger = logging.getLogger(__name__)

COMMAND_TIMEOUT = 30.0  # seconds to wait for one step

# Transient infrastructure errors that warrant a retry
RETRYABLE = (ConnectionError, TimeoutError, asyncio.TimeoutError)


class TaskFailedError(RuntimeError):
    """A step reported FAILED; the workflow must not continue on defaults."""

    def __init__(self, result: AgentResult) -> None:
        super().__init__(f"{result.task_type} failed: {result.error or 'no error message'}")
        self.result = result


def raise_if_failed(result: AgentResult) -> AgentResult:
    if result.status == TaskStatus.FAILED.value:
        raise TaskFailedError(result)
    return result


def make_command(
    workflow_id: str,
    ticket_id: str,
    task_type: TaskType,
    payload: dict,
    correlation_id: str | None = None,
) -> AgentCommand:
    return AgentCommand(
        workflow_id=workflow_id,
        ticket_id=ticket_id,
        task_type=task_type,
        payload=payload,
        correlation_id=correlation_id or new_id(),
    )


class StepRunner(Protocol):
    async def run(
        self, workflow_id: str, ticket_id: str, task_type: TaskType, payload: dict
    ) -> AgentResult:
        """Run one step and return its result; raise TaskFailedError on FAILED."""
        ...

    async def run_many(
        self, workflow_id: str, ticket_id: str, tasks: list[tuple[TaskType, dict]]
    ) -> list[AgentResult]:
        """Run independent steps concurrently; results in the order of `tasks`."""
        ...


class InProcessStepRunner:
    """Each step calls its handler in this process, retrying transient errors."""

    def __init__(
        self,
        registry: HandlerRegistry,
        timeout: float = COMMAND_TIMEOUT,
        retry_wait: wait_base | None = None,
    ) -> None:
        self._registry = registry
        self._timeout = timeout
        self._retry_wait = retry_wait or wait_exponential(multiplier=0.5, min=0.5, max=8)

    async def run(
        self, workflow_id: str, ticket_id: str, task_type: TaskType, payload: dict
    ) -> AgentResult:
        command = make_command(workflow_id, ticket_id, task_type, payload)
        started = time.monotonic()
        try:
            data = await self._dispatch_with_retry(command)
        except Exception as exc:
            logger.error(
                "Step failed  task_type=%s  wf=%s  error=%s: %s",
                task_type.value,
                workflow_id,
                type(exc).__name__,
                exc,
            )
            result = self._result(command, TaskStatus.FAILED, {}, f"{type(exc).__name__}: {exc}")
        else:
            result = self._result(command, TaskStatus.COMPLETED, data, None)
        record_task_duration(task_type=task_type.value, seconds=time.monotonic() - started)
        return raise_if_failed(result)

    async def run_many(
        self, workflow_id: str, ticket_id: str, tasks: list[tuple[TaskType, dict]]
    ) -> list[AgentResult]:
        return list(
            await asyncio.gather(*[self.run(workflow_id, ticket_id, t, p) for t, p in tasks])
        )

    async def _dispatch_with_retry(self, command: AgentCommand) -> dict:
        async for attempt in AsyncRetrying(
            retry=retry_if_exception_type(RETRYABLE),
            stop=stop_after_attempt(settings.worker.max_retries),
            wait=self._retry_wait,
            reraise=True,
        ):
            with attempt:
                if attempt.retry_state.attempt_number > 1:
                    inc_worker_retries(task_type=str(command.task_type))
                return await asyncio.wait_for(
                    self._registry.dispatch(command), timeout=self._timeout
                )
        raise RuntimeError("unreachable: AsyncRetrying re-raises after the last attempt")

    @staticmethod
    def _result(
        command: AgentCommand, status: TaskStatus, data: dict, error: str | None
    ) -> AgentResult:
        return AgentResult(
            workflow_id=command.workflow_id,
            ticket_id=command.ticket_id,
            task_id=command.task_id,
            task_type=command.task_type,
            status=status,
            result=data,
            error=error,
            correlation_id=command.correlation_id,
            causation_id=command.event_id,
        )
