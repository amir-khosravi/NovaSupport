# Architecture decision records

Each record explains one significant design choice: the context, the decision, the
alternatives and the trade-offs. Records are never edited after they are accepted;
a new record supersedes an old one.

| # | Decision | Status |
|---|---|---|
| [0001](0001-event-driven-workers-over-kafka.md) | Run ticket steps on Kafka workers | superseded by 0008 |
| [0002](0002-langgraph-for-workflow-orchestration.md) | Use LangGraph to define the ticket workflow | accepted |
| [0003](0003-mcp-for-operational-data.md) | Expose operational data through an MCP server | accepted, under review |
| [0004](0004-local-embeddings-and-qdrant.md) | Local embeddings with Qdrant for policy retrieval | accepted |
| [0005](0005-deterministic-policy-engine.md) | Decide the action and refund in Python, not in the prompt | accepted |
| [0006](0006-evaluation-set-and-gates.md) | Check evaluation cases against the rules, and gate on safety before quality | accepted |
| [0007](0007-reported-problem-before-automatic-rules.md) | Check the customer's reported problem before the automatic express-delay rules | accepted |
| [0008](0008-ticket-workers-with-durable-workflow.md) | Run each ticket's workflow in one worker, with its state in PostgreSQL | accepted |

New record: copy `template.md` to `NNNN-short-title.md` and add it to the table.
