"""
How a workflow step is executed.

The graph nodes decide *what* to run; a StepRunner decides *where*:

- KafkaStepRunner sends an AgentCommand on the command topic and waits for the matching
  AgentResult through the ResultBus (the step-per-message design of ADR 0001).
- InProcessStepRunner calls the worker's handler registry directly, in the same process
  (the ticket-worker design of ADR 0008).

Both return an AgentResult and raise TaskFailedError on FAILED, so the graph behaves the
same either way.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Protocol

from tenacity import AsyncRetrying, retry_if_exception_type, stop_after_attempt
from tenacity.wait import wait_base, wait_exponential

from novasupport.config.settings import settings
from novasupport.orchestrator.result_bus import ResultBus
from novasupport.streaming.producer import KafkaEventProducer
from novasupport.streaming.schemas import AgentCommand, AgentResult, TaskStatus, TaskType, new_id
from novasupport.worker.registry import HandlerRegistry

logger = logging.getLogger(__name__)

COMMAND_TIMEOUT = 30.0  # seconds to wait for one step

# Transient infrastructure errors that warrant a retry (same policy as the Kafka worker)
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


class KafkaStepRunner:
    """Each step is a command on Kafka, answered by a worker through the ResultBus."""

    def __init__(
        self,
        producer: KafkaEventProducer,
        result_bus: ResultBus,
        timeout: float = COMMAND_TIMEOUT,
    ) -> None:
        self._producer = producer
        self._bus = result_bus
        self._timeout = timeout

    async def run(
        self, workflow_id: str, ticket_id: str, task_type: TaskType, payload: dict
    ) -> AgentResult:
        [result] = await self.run_many(workflow_id, ticket_id, [(task_type, payload)])
        return result

    async def run_many(
        self, workflow_id: str, ticket_id: str, tasks: list[tuple[TaskType, dict]]
    ) -> list[AgentResult]:
        commands = [make_command(workflow_id, ticket_id, t, p) for t, p in tasks]
        # Subscribe every future BEFORE sending, so a fast worker's result is never missed.
        futures = [self._bus.subscribe(c.correlation_id) for c in commands]
        await asyncio.gather(
            *[
                self._producer.send(settings.kafka.command_topic, c, key=workflow_id)
                for c in commands
            ]
        )
        names = ", ".join(t.value for t, _ in tasks)
        logger.info("Dispatched [%s]  wf=%s", names, workflow_id)

        try:
            results = await asyncio.gather(
                *[asyncio.wait_for(f, timeout=self._timeout) for f in futures]
            )
        except TimeoutError:
            for command, future in zip(commands, futures):
                if not future.done():
                    self._bus.unsubscribe(command.correlation_id)
            raise TimeoutError(f"No result for [{names}] within {self._timeout}s")

        logger.info("Completed  [%s]  wf=%s", names, workflow_id)
        return [raise_if_failed(r) for r in results]


class InProcessStepRunner:
    """Each step calls the handler in this process, with the worker's retry policy."""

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
