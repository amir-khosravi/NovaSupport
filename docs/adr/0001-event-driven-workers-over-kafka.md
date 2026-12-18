# 0001. Run ticket steps on Kafka workers

- Status: superseded by 0008
- Date: 2026-12-16 (records a choice made during the initial build)

## Context

A ticket goes through several steps with very different costs: database lookups take
milliseconds, LLM calls take seconds and are rate-limited. Ticket volume is bursty
(sales, carrier outages). We want to scale the slow steps independently, survive a
worker crash without losing work, and keep a replayable record of what happened.

## Decision

The API publishes `ticket.created` to Kafka (Redpanda locally). The orchestrator sends
each step as an `AgentCommand` on `agent.commands` and waits for an `AgentResult` on
`agent.results`, matched by correlation ID. Workers in one consumer group execute steps.

## Alternatives considered

| Option | Why not |
|---|---|
| Call every step in-process inside the API | One slow LLM call blocks the request; no independent scaling; a crash loses the ticket. |
| Celery or RQ task queue | Fine for jobs, but no durable, replayable log and weaker ordering per ticket. |
| Durable workflow engine (Temporal) | Strong fit; gives retries and state for free. Heavier to operate and less common in job descriptions we target. Revisit if the custom request/reply grows. |

## Consequences

- Workers scale on queue depth, and a crashed worker's message is picked up by another.
- Request/reply over Kafka is not built in; we maintain `ResultBus` and its timeouts.
- The orchestrator holds waiting requests in memory, so today it runs as one replica.
  Durable workflow state is planned (see CONTRIBUTING.md, Direction).
- Partition count caps worker parallelism (6 partitions = at most 6 active consumers).
