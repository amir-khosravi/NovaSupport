# 0008. Run each ticket's workflow in one worker, with its state in PostgreSQL

- Status: accepted
- Date: 2026-12-18
- Supersedes: [0001](0001-event-driven-workers-over-kafka.md)

## Context

ADR 0001 sends every step of a ticket over Kafka: the orchestrator publishes an
`AgentCommand`, a worker runs it, and the orchestrator waits for the matching
`AgentResult`. That is about 14 Kafka hops per ticket, and it has three costs we now feel:

- **One orchestrator only.** Waiting requests are futures in one process's memory, and
  every replica would share the results consumer group, so a result can land on a replica
  that is not waiting for it. The orchestrator cannot scale out.
- **A restart loses tickets.** `ticket.created` is committed when the workflow starts, and
  the workflow's progress lives only in memory. A pod restart mid-ticket leaves the ticket
  with no terminal state, which breaks the rule that every ticket ends completed,
  escalated or failed.
- **Request/reply we maintain ourselves.** `ResultBus`, correlation IDs and per-step
  timeouts are custom code that Kafka was not designed for.

The steps of one ticket are sequential and tightly coupled. The things Kafka is good at,
decoupling services and absorbing load spikes, matter at the edges of the system, not
between the steps of one ticket.

## Decision

Keep Kafka at the edges and run the whole workflow of a ticket inside one worker.

- A pool of **ticket workers** consumes `ticket.created`. Each worker runs the LangGraph
  workflow in-process and calls the step handlers directly.
- A **LangGraph PostgreSQL checkpointer** saves the state after every step, keyed by the
  workflow ID. A worker that crashes leaves the message uncommitted; whichever worker
  receives it next resumes from the last saved step instead of starting over.
- Each outcome is published on `ticket.completed` or `ticket.escalated`. Their event schemas
  exist today, but nothing publishes them yet.
- Later, a ticket that needs a person (a refund approval, or a missing order number from
  the customer) pauses with LangGraph's `interrupt` and resumes on any worker, even days
  later.

The migration goes in small steps that each leave `main` working: first a seam so a step
can run in-process or over Kafka, then the checkpointer and the ticket worker, then removal
of the orchestrator, `ResultBus` and the command topics.

## Alternatives considered

| Option | Why not |
|---|---|
| Keep step-per-message, make the orchestrator stateless (resume from each `agent.results` event) | Keeps 14 hops per ticket and the custom request/reply; the graph becomes an event handler that is harder to read and test. |
| Temporal | The strongest fit for durable workflows (retries, timers, signals), but another cluster to run. The right next step if workflows grow long-running or cross-team. |
| Celery or RQ for the whole ticket | No durable per-step state; a crash mid-ticket repeats finished steps, including LLM calls. |
| Sticky partitions (route all of a ticket's results to one orchestrator) | Still loses in-flight tickets on restart, and rebalancing moves tickets between replicas mid-flight. |

## Consequences

- Any number of ticket workers can run; any of them can finish any ticket. Scaling is by
  consumer lag on `ticket.created`, capped by its partition count.
- A restart no longer loses a ticket: the redelivered message resumes from the checkpoint.
- Steps are no longer scaled separately. LLM calls are I/O-bound, so concurrency inside a
  worker (bounded by a setting) replaces separate worker pools.
- A step can run twice if a worker dies after the step finishes and before the checkpoint is
  written. Steps that change something outside the workflow (a refund, an email) must be
  idempotent, keyed by workflow ID and step.
- PostgreSQL becomes a hard dependency of the workflow, not only of reporting.
- `ResultBus`, `agent.commands`, `agent.results` and the orchestrator deployment go away once
  the migration finishes; the Kubernetes manifests and README change with it.
