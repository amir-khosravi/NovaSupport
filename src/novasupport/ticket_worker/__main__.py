"""
NovaSupport ticket worker: runs whole ticket workflows with durable state (ADR 0008).

Run:
    python -m novasupport.ticket_worker
"""

from __future__ import annotations

import asyncio
import logging
import signal
from typing import Any

from novasupport.config.settings import settings
from novasupport.orchestrator.graph import build_graph
from novasupport.orchestrator.steps import InProcessStepRunner
from novasupport.persistence.workflow_repository import WorkflowRepository
from novasupport.streaming.producer import KafkaEventProducer
from novasupport.ticket_worker.checkpointer import postgres_checkpointer
from novasupport.ticket_worker.service import TicketWorker
from novasupport.worker.handlers import registry  # registers all handlers

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-7s  %(name)s  %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger(__name__)


async def _connect_redis() -> Any:
    try:
        import redis.asyncio as aioredis

        client = aioredis.from_url(settings.redis.url, socket_connect_timeout=2, socket_timeout=2)
        await client.ping()
        return client
    except Exception as exc:
        logger.warning("Redis unavailable (%s): step events disabled", exc)
        return None


async def main() -> None:
    repo = await WorkflowRepository.from_settings()
    if not repo.is_connected:
        raise RuntimeError("The ticket worker needs PostgreSQL to record workflow state")
    redis = await _connect_redis()
    producer = KafkaEventProducer()
    await producer.start()

    async with postgres_checkpointer(max_size=settings.worker.concurrency + 2) as checkpointer:
        worker = TicketWorker(
            graph=build_graph(checkpointer=checkpointer),
            steps=InProcessStepRunner(registry, timeout=settings.worker.task_timeout_seconds),
            repo=repo,
            redis=redis,
            producer=producer,
        )
        await worker.start()
        logger.info("Registered step handlers: %s", registry.registered_types)

        run = asyncio.create_task(worker.run())
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, run.cancel)
            except NotImplementedError:
                pass  # Windows
        try:
            await run
        except asyncio.CancelledError:
            pass
        finally:
            await worker.stop()
            await producer.stop()
            await repo.close()
            if redis is not None:
                await redis.aclose()
            logger.info("Ticket worker stopped")


if __name__ == "__main__":
    asyncio.run(main())
