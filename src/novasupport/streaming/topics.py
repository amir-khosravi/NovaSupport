"""
Kafka topic definitions for NovaSupport.

Single source of truth for topic names, partition counts, and retention.
Import this module wherever a topic name or config is needed.
"""

from dataclasses import dataclass

from novasupport.config.settings import settings


@dataclass(frozen=True)
class TopicConfig:
    name: str
    partitions: int
    replication_factor: int
    retention_ms: int = 7 * 24 * 60 * 60 * 1000  # 7 days


# ──────────────────────────────────────────────────────────────────────────────
# Topic definitions
# ──────────────────────────────────────────────────────────────────────────────

TICKET_CREATED = TopicConfig(
    name=settings.kafka.ticket_topic,
    partitions=settings.kafka.ticket_partitions,  # each ticket-worker consumer reads one or more
    replication_factor=settings.kafka.replication_factor,
)

TICKET_COMPLETED = TopicConfig(
    name=settings.kafka.completed_topic,
    partitions=3,
    replication_factor=settings.kafka.replication_factor,
)

TICKET_ESCALATED = TopicConfig(
    name=settings.kafka.escalated_topic,
    partitions=3,
    replication_factor=settings.kafka.replication_factor,
)

# Ordered list used by create_topics.py
ALL_TOPICS: list[TopicConfig] = [
    TICKET_CREATED,
    TICKET_COMPLETED,
    TICKET_ESCALATED,
]
