# 0002. Use LangGraph to define the ticket workflow

- Status: accepted
- Date: 2026-12-16 (records a choice made during the initial build)

## Context

The ticket flow has branches (missing info escalates early, quality failure escalates
late), a parallel fan-out (order, shipment, customer) and will gain human approval steps.
We want the flow to be explicit, testable node by node, and observable.

## Decision

Define the flow as a LangGraph `StateGraph` with typed state (`WorkflowState`), one node
per step, and routing functions for the branches.

## Alternatives considered

| Option | Why not |
|---|---|
| Plain `async` function with if/else | Simple today, but branches, retries and human-in-the-loop pauses get tangled; no checkpointing. |
| Temporal / Step Functions | See ADR 0001; more infrastructure for the same graph. |
| A fully autonomous tool-calling agent | Less predictable for decisions that move money; harder to test and audit. |

## Consequences

- Each node is a small async function that unit tests can call directly.
- LangGraph's checkpointer can make workflow state durable, which removes the
  single-replica limit in ADR 0001.
- We depend on a fast-moving library; versions are pinned in `uv.lock`.
