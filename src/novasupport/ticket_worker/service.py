"""
TicketWorker: runs each ticket's whole workflow in this process (ADR 0008).

- Consumes `ticket.created` with several consumers in one group, so tickets run
  concurrently and each consumer commits a ticket's offset only after the workflow
  reaches a terminal state.
- Steps run in-process through an InProcessStepRunner.
- The graph is compiled with a checkpointer and run with thread_id = workflow_id. When a
  worker dies mid-ticket, the message is redelivered and the next worker resumes from
  the last finished step instead of starting over.
- A workflow that raises ends in the `failed` terminal state.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any

from aiokafka import ConsumerRecord
from langchain_core.runnables import RunnableConfig
from langgraph.graph.state import CompiledStateGraph

from novasupport.config.settings import settings
from novasupport.orchestrator.failure import record_workflow_failure
from novasupport.orchestrator.graph import WorkflowContext
from novasupport.orchestrator.steps import StepRunner
from novasupport.persistence.workflow_repository import WorkflowRepository
from novasupport.streaming.consumer import KafkaEventConsumer
from novasupport.streaming.schemas import TicketCreatedEvent, deserialize_ticket_created

logger = logging.getLogger(__name__)

DEFAULT_GROUP_ID = "novasupport-ticket-workers"


def initial_state(ticket: TicketCreatedEvent) -> dict:
    return {
        "workflow_id": ticket.workflow_id,
        "ticket_id": ticket.ticket_id,
        "customer_id": ticket.customer_id,
        "order_id": ticket.order_id,
        "message": ticket.message,
        "language": ticket.language,
    }


class TicketWorker:
    def __init__(
        self,
        graph: CompiledStateGraph,
        steps: StepRunner,
        repo: WorkflowRepository | None,
        redis: Any = None,
        *,
        group_id: str = DEFAULT_GROUP_ID,
        consumers: int | None = None,
        bootstrap_servers: str | None = None,
    ) -> None:
        if graph.checkpointer is None:
            raise ValueError("TicketWorker needs a graph compiled with a checkpointer")
        self._graph = graph
        self._ctx = WorkflowContext(steps=steps, repo=repo, redis=redis)
        self._group_id = group_id
        self._consumer_count = consumers or settings.worker.concurrency
        self._bootstrap = bootstrap_servers or settings.kafka.bootstrap_servers
        self._consumers: list[KafkaEventConsumer] = []

    # ── one ticket ────────────────────────────────────────────────────────────

    async def handle_ticket(self, ticket: TicketCreatedEvent) -> dict:
        """Run the ticket's workflow, or resume it from its last checkpoint.

        Returns the final state. A ticket that already finished is not run again.
        """
        config: RunnableConfig = {
            "configurable": {"thread_id": ticket.workflow_id, "ctx": self._ctx}
        }
        saved = await self._graph.aget_state(config)
        if saved.values and not saved.next:
            logger.info(
                "Already finished, skipping  wf=%s  ticket=%s",
                ticket.workflow_id,
                ticket.ticket_id,
            )
            return dict(saved.values)

        if saved.values:
            logger.info(
                "Resuming at %s  wf=%s  ticket=%s",
                ", ".join(saved.next),
                ticket.workflow_id,
                ticket.ticket_id,
            )
            graph_input = None  # continue from the checkpoint
        else:
            logger.info("Workflow START  wf=%s  ticket=%s", ticket.workflow_id, ticket.ticket_id)
            graph_input = initial_state(ticket)

        try:
            final = await self._graph.ainvoke(graph_input, config=config)
        except Exception as exc:
            logger.error(
                "Workflow FAILED  wf=%s  ticket=%s  error=%s",
                ticket.workflow_id,
                ticket.ticket_id,
                type(exc).__name__,
            )
            await record_workflow_failure(self._ctx.repo, self._ctx.redis, ticket, exc)
            return {}

        logger.info(
            "Workflow END  wf=%s  ticket=%s  action=%s",
            ticket.workflow_id,
            ticket.ticket_id,
            final.get("final_action", "unknown"),
        )
        return final

    # ── Kafka ─────────────────────────────────────────────────────────────────

    async def _on_record(self, record: ConsumerRecord) -> None:
        try:
            ticket = deserialize_ticket_created(record.value)
        except Exception as exc:
            logger.error("Cannot deserialize ticket at offset=%d: %s", record.offset, exc)
            return  # poison pill: commit and move on
        await self.handle_ticket(ticket)

    async def _on_give_up(self, record: ConsumerRecord, exc: Exception) -> None:
        """The workflow could not even start (e.g. the checkpoint store is down)."""
        ticket = deserialize_ticket_created(record.value)
        await record_workflow_failure(self._ctx.repo, self._ctx.redis, ticket, exc)

    async def start(self) -> None:
        self._consumers = [
            KafkaEventConsumer(
                topic=settings.kafka.ticket_topic,
                handler=self._on_record,
                group_id=self._group_id,
                bootstrap_servers=self._bootstrap,
                on_give_up=self._on_give_up,
            )
            for _ in range(self._consumer_count)
        ]
        for consumer in self._consumers:
            await consumer.start()
        logger.info(
            "TicketWorker started  topic=%s  group=%s  consumers=%d",
            settings.kafka.ticket_topic,
            self._group_id,
            self._consumer_count,
        )

    async def run(self) -> None:
        if not self._consumers:
            raise RuntimeError("Call start() before run()")
        await asyncio.gather(*(c.run() for c in self._consumers))

    async def stop(self) -> None:
        for consumer in self._consumers:
            await consumer.stop()
        self._consumers = []
