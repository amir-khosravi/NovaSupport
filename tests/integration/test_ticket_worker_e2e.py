"""
End to end through Kafka (ADR 0008): a ticket published on a ticket topic is picked up by
a TicketWorker, run with the real step handlers and a PostgreSQL checkpointer, and its
outcome is published on ticket.completed.

Requires: docker compose up -d redpanda postgres redis qdrant, seeded data and the MCP server
(the same setup as the other integration tests).
"""

from __future__ import annotations

import asyncio
import json
from decimal import Decimal

from aiokafka import AIOKafkaConsumer
from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from aiokafka.errors import TopicAlreadyExistsError

from novasupport.config.settings import settings
from novasupport.orchestrator.graph import build_graph
from novasupport.orchestrator.steps import InProcessStepRunner
from novasupport.streaming.producer import KafkaEventProducer
from novasupport.streaming.schemas import TicketCreatedEvent, new_id
from novasupport.ticket_worker.checkpointer import postgres_checkpointer
from novasupport.ticket_worker.service import TicketWorker
from novasupport.worker.handlers import registry

BOOTSTRAP = settings.kafka.bootstrap_servers


async def _create_topics(*names: str) -> None:
    """Create topics up front, so consumers are assigned partitions straight away."""
    admin = AIOKafkaAdminClient(bootstrap_servers=BOOTSTRAP)
    await admin.start()
    try:
        for name in names:
            try:
                await admin.create_topics([NewTopic(name, num_partitions=2, replication_factor=1)])
            except TopicAlreadyExistsError:
                pass
    finally:
        await admin.close()


async def _wait_for_outcome(consumer: AIOKafkaConsumer, workflow_id: str) -> dict:
    async for record in consumer:
        event = json.loads(record.value)
        if event.get("workflow_id") == workflow_id:
            return event
    raise AssertionError("consumer stopped")


async def test_a_ticket_goes_from_kafka_to_a_published_outcome() -> None:
    topic = f"ticket.created.e2e-{new_id()[:8]}"  # this test's own topic: no old messages
    ticket = TicketCreatedEvent(
        ticket_id="TKT-E2E-TW",
        customer_id="C-0020",
        order_id="ORD-0001",
        message="My express delivery is late. I want a refund please.",
    )

    await _create_topics(topic, settings.kafka.completed_topic, settings.kafka.escalated_topic)

    outcomes = AIOKafkaConsumer(
        settings.kafka.completed_topic,
        settings.kafka.escalated_topic,
        bootstrap_servers=BOOTSTRAP,
        group_id=f"e2e-outcomes-{new_id()[:8]}",
        auto_offset_reset="latest",
    )
    await outcomes.start()
    producer = KafkaEventProducer(bootstrap_servers=BOOTSTRAP)
    await producer.start()

    async with postgres_checkpointer() as checkpointer:
        worker = TicketWorker(
            graph=build_graph(checkpointer=checkpointer),
            steps=InProcessStepRunner(registry, timeout=30.0),
            repo=None,
            producer=producer,
            group_id=f"e2e-ticket-workers-{new_id()[:8]}",
            consumers=2,
            bootstrap_servers=BOOTSTRAP,
            topic=topic,
        )
        await worker.start()
        running = asyncio.create_task(worker.run())
        try:
            await asyncio.sleep(1.0)  # let the outcome consumer get its partitions
            await producer.send(topic, ticket, key=ticket.workflow_id)
            event = await asyncio.wait_for(
                _wait_for_outcome(outcomes, ticket.workflow_id), timeout=90.0
            )
            saved = await worker._graph.aget_state(
                {"configurable": {"thread_id": ticket.workflow_id}}
            )
        finally:
            running.cancel()
            await asyncio.gather(running, return_exceptions=True)
            await worker.stop()
            await producer.stop()
            await outcomes.stop()

    assert event["event_type"] == "ticket.completed"
    assert event["resolution"]["action"] == "refund_shipping_fee"
    assert Decimal(event["resolution"]["refund_amount"]) > 0
    # The checkpoint holds the finished workflow, so a redelivery would not run it again.
    assert saved.values["completed"] is True
    assert not saved.next
