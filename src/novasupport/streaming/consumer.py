"""
Kafka consumer wrapper for NovaSupport.

Wraps aiokafka with:
  - manual offset commit (offset committed only after successful processing)
  - typed message delivery via callback
  - graceful shutdown on SIGINT / cancellation
  - async context manager
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from types import TracebackType

from aiokafka import AIOKafkaConsumer, ConsumerRecord, TopicPartition

from novasupport.config.settings import settings

logger = logging.getLogger(__name__)

# Type alias: handler receives raw bytes, returns nothing (processes in-place)
MessageHandler = Callable[[ConsumerRecord], Awaitable[None]]
# Called once a message has failed max_attempts times, before its offset is committed.
GiveUpHandler = Callable[[ConsumerRecord, Exception], Awaitable[None]]


class KafkaEventConsumer:
    """
    Async Kafka consumer that calls a handler for every message.

    Manual offset commit ensures a message is only marked as "done"
    AFTER the handler completes successfully.  If the process crashes
    mid-handler, the message will be re-delivered on restart.

    Usage:
        async def handle(record: ConsumerRecord) -> None:
            event = deserialize_ticket_created(record.value)
            ...

        async with KafkaEventConsumer("ticket.created", handle) as consumer:
            await consumer.run()
    """

    def __init__(
        self,
        topic: str,
        handler: MessageHandler,
        group_id: str | None = None,
        bootstrap_servers: str | None = None,
        auto_offset_reset: str = "earliest",
        max_attempts: int = 5,
        retry_backoff_s: float = 1.0,
        on_give_up: GiveUpHandler | None = None,
    ) -> None:
        self._topic = topic
        self._max_attempts = max_attempts
        self._retry_backoff_s = retry_backoff_s
        self._on_give_up = on_give_up
        self._handler = handler
        self._group_id = group_id or settings.kafka.consumer_group
        self._bootstrap = bootstrap_servers or settings.kafka.bootstrap_servers
        self._auto_offset_reset = auto_offset_reset
        self._consumer: AIOKafkaConsumer | None = None
        self._running = False

    async def start(self) -> None:
        self._consumer = AIOKafkaConsumer(
            self._topic,
            bootstrap_servers=self._bootstrap,
            group_id=self._group_id,
            # Manual commit: we commit only after successful processing
            enable_auto_commit=False,
            auto_offset_reset=self._auto_offset_reset,
            request_timeout_ms=15_000,
            # Receive raw bytes; handler decides how to deserialize
            value_deserializer=None,
        )
        await self._consumer.start()
        self._running = True
        logger.info(
            "Consumer started",
            extra={"topic": self._topic, "group": self._group_id},
        )

    async def stop(self) -> None:
        self._running = False
        if self._consumer:
            await self._consumer.stop()
            self._consumer = None

    async def run(self) -> None:
        """
        Process messages in order until stop() is called or cancelled.

        Kafka commits a position, not a message: committing offset N+1 marks every
        earlier message done. So a failed message must be dealt with before the
        consumer moves past it:
          1. Handler fails  -> seek back to the same offset and retry after a backoff
          2. Fails max_attempts times -> on_give_up (e.g. dead-letter it), then commit
          3. Handler succeeds -> commit
        """
        if self._consumer is None:
            raise RuntimeError("Consumer not started")

        attempts: dict[tuple[int, int], int] = {}
        try:
            async for record in self._consumer:
                if not self._running:
                    break
                key = (record.partition, record.offset)
                try:
                    await self._handler(record)
                except Exception as exc:
                    attempts[key] = attempts.get(key, 0) + 1
                    if attempts[key] < self._max_attempts:
                        logger.warning(
                            "Handler failed (attempt %d/%d) — redelivering",
                            attempts[key],
                            self._max_attempts,
                            exc_info=True,
                            extra={
                                "topic": record.topic,
                                "partition": record.partition,
                                "offset": record.offset,
                            },
                        )
                        self._consumer.seek(
                            TopicPartition(record.topic, record.partition), record.offset
                        )
                        await asyncio.sleep(self._retry_backoff_s * 2 ** (attempts[key] - 1))
                        continue
                    logger.error(
                        "Handler failed %d times — giving up on this message",
                        attempts[key],
                        exc_info=True,
                        extra={
                            "topic": record.topic,
                            "partition": record.partition,
                            "offset": record.offset,
                        },
                    )
                    if self._on_give_up is not None:
                        await self._on_give_up(record, exc)
                attempts.pop(key, None)
                await self._consumer.commit()
        except asyncio.CancelledError:
            logger.info("Consumer cancelled, shutting down cleanly")
        finally:
            await self.stop()

    # ── async context manager ──────────────────────────────────────────────

    async def __aenter__(self) -> KafkaEventConsumer:
        await self.start()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        await self.stop()
