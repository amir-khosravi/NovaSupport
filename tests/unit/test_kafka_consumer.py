"""KafkaEventConsumer: a failed message is retried or handed off, never silently skipped."""

from __future__ import annotations

from typing import Any
from unittest.mock import AsyncMock, MagicMock

from aiokafka import TopicPartition

from novasupport.streaming.consumer import KafkaEventConsumer


def _record(offset: int) -> Any:
    r = MagicMock()
    r.topic, r.partition, r.offset, r.value = "agent.commands", 0, offset, b"{}"
    return r


class _FakeAIOKafka:
    """Yields records; a seek() re-queues the record at that offset."""

    def __init__(self, records: list[Any]) -> None:
        self._queue = list(records)
        self._all = {r.offset: r for r in records}
        self.commit = AsyncMock()
        self.stop = AsyncMock()
        self.seeks: list[tuple[TopicPartition, int]] = []

    def seek(self, tp: TopicPartition, offset: int) -> None:
        self.seeks.append((tp, offset))
        self._queue.insert(0, self._all[offset])

    def __aiter__(self) -> _FakeAIOKafka:
        return self

    async def __anext__(self) -> Any:
        if not self._queue:
            raise StopAsyncIteration
        return self._queue.pop(0)


def _consumer(handler: Any, fake: _FakeAIOKafka, **kw: Any) -> KafkaEventConsumer:
    c = KafkaEventConsumer("agent.commands", handler, group_id="g", retry_backoff_s=0, **kw)
    c._consumer = fake  # type: ignore[assignment]
    c._running = True
    return c


async def test_failed_message_is_redelivered_before_moving_on() -> None:
    calls: list[int] = []

    async def flaky(record: Any) -> None:
        calls.append(record.offset)
        if record.offset == 1 and calls.count(1) == 1:
            raise RuntimeError("transient")

    fake = _FakeAIOKafka([_record(1), _record(2)])
    await _consumer(flaky, fake).run()

    assert calls == [1, 1, 2]  # offset 1 retried before offset 2 is processed
    assert fake.seeks == [(TopicPartition("agent.commands", 0), 1)]


async def test_gives_up_after_max_attempts_and_hands_off() -> None:
    async def always_fails(record: Any) -> None:
        raise RuntimeError("poison")

    gave_up: list[int] = []

    async def on_give_up(record: Any, exc: Exception) -> None:
        gave_up.append(record.offset)

    fake = _FakeAIOKafka([_record(7)])
    await _consumer(always_fails, fake, max_attempts=3, on_give_up=on_give_up).run()

    assert gave_up == [7]
    assert len(fake.seeks) == 2  # attempts 1 and 2 re-seek; attempt 3 gives up
    fake.commit.assert_awaited_once()  # committed only after the hand-off
