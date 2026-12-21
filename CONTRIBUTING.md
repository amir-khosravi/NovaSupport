# NovaSupport

Event-driven support platform for e-commerce tickets. A FastAPI service takes tickets,
and ticket workers run each ticket's LangGraph workflow in-process, with its state
checkpointed in PostgreSQL (Claude for language, PostgreSQL through MCP for order data,
Qdrant for policy RAG). Kafka carries tickets in and outcomes out.

This file holds the rules for changing the code. How to run the system for a demo is in
`README.md`; design decisions and their reasons are in `docs/adr/`.

## Commands

Use `uv`. Never `pip install` into the project.

| Task | Command |
|---|---|
| Install | `uv sync --extra dev` |
| Lint and format check | `uv run ruff check . && uv run ruff format --check .` |
| Type check | `uv run mypy` |
| Unit tests (no network, no Docker) | `uv run pytest tests/unit -q` |
| One test | `uv run pytest tests/unit/test_api.py::test_name -q` |
| Integration tests (needs `docker compose up -d redpanda postgres redis qdrant`) | `uv run pytest tests/integration -m integration` |
| Whole stack | `docker compose up -d --build`, then http://localhost:8000 |
| Pre-commit hooks | `uv run pre-commit install` once; they run on every commit |
| LLM evaluation (real Claude API, costs money) | `uv run pytest tests/evaluation/test_quality.py -m evaluation` locally, or the **LLM evaluation** workflow in CI (runs on PRs that touch prompts, policy, retrieval or evals) |

## Layout

| Path | What lives there |
|---|---|
| `src/novasupport/api/` | FastAPI intake, SSE stream, static UI |
| `src/novasupport/orchestrator/` | LangGraph workflow (`graph.py`), runner, result bus |
| `src/novasupport/ticket_worker/` | Ticket worker: runs whole workflows in-process with a PostgreSQL checkpointer (ADR 0008) |
| `src/novasupport/worker/` | Kafka consumer, retry/DLQ/idempotency (`service.py`), task handlers |
| `src/novasupport/agents/` | Claude calls: triage (category and claims), responder |
| `src/novasupport/policy/` | Deterministic resolution rules: action and refund amount |
| `src/novasupport/streaming/` | Kafka event schemas, producer, consumer |
| `src/novasupport/rag/` | Chunker, embedder, Qdrant indexer and retriever |
| `src/novasupport/mcp_servers/` | MCP server and client for operational data |
| `src/novasupport/persistence/` | Workflow state repository (PostgreSQL) |
| `src/novasupport/config/settings.py` | All settings, read from environment |
| `deploy/` | Kustomize manifests, Terraform for Azure |
| `docs/adr/` | Architecture decision records |

## Architecture rules

- Services communicate only through Kafka events defined in `src/novasupport/streaming/schemas.py`. Changing
  an event means bumping `schema_version` and keeping consumers able to read the old shape.
- Every ticket must end in exactly one terminal state (completed, escalated or failed), saved
  in PostgreSQL and announced on the SSE stream. A code path that can leave a ticket hanging is a bug.
- No fake or mock data outside `tests/`. When a lookup fails or returns nothing, the ticket escalates.
- The customer on a ticket must own the order on that ticket. Check it against the database.
- Money is `Decimal` in new code, never `float`.
- Read settings only through `novasupport.config.settings.settings`; no `os.environ` reads elsewhere.
- Logs carry `workflow_id` and `ticket_id`. Never log emails, names, or message bodies.

## Direction (in progress, see the plan in the project)

New code should move toward these; do not add code that moves away from them.

- The LLM extracts facts and writes replies; deterministic, unit-tested Python decides the action
  and the refund amount.
- Workflow state is durable (LangGraph checkpointer in PostgreSQL), so any ticket worker can
  continue any ticket. The old step-per-message path (orchestrator, result bus, step workers)
  is being removed; do not build on it.

## Working conventions

- One concern per pull request. Branch names: `feat/…`, `fix/…`, `chore/…`, `docs/…`.
- Conventional commit messages (`fix(orchestrator): persist workflow state`).
- Bug fixes start with a failing test that reproduces the bug.
- A change to a prompt or model needs an evaluation run on the pull request (the LLM evaluation
  workflow posts its results in the job summary).
- Evaluation cases live in `data/evaluation/cases.json`. A policy rule change updates the cases it
  affects in the same pull request; `tests/unit/test_evaluation_dataset.py` names them.
- A significant design choice gets an ADR in `docs/adr/` (copy `docs/adr/template.md`).
- Keep `README.md` true: it must not claim anything the code does not do.
- Definition of done: CI green (lint, format, types, unit and integration tests), docs updated.
