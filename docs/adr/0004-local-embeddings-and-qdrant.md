# 0004. Local embeddings with Qdrant for policy retrieval

- Status: accepted
- Date: 2026-12-16 (records a choice made during the initial build)

## Context

Resolution must follow written policies (refunds, delays, damage). The policy set is
small (9 documents, 73 chunks) and changes rarely.

## Decision

Chunk policies by `##` section, embed with `all-MiniLM-L6-v2` (384 dimensions, runs on
CPU), store in Qdrant, and retrieve the top 3 by cosine similarity.

## Alternatives considered

| Option | Why not |
|---|---|
| Hosted embedding API | Better quality, but a per-call cost, a network dependency and a second vendor for a tiny corpus. |
| Put every policy in the prompt | Works at this size; stops working as policies grow, and costs tokens on every call. |
| pgvector in the existing PostgreSQL | One less service; a good option. Qdrant was chosen for filtering and to show a dedicated vector store. |

## Consequences

- No API cost for retrieval; the worker image carries PyTorch (CPU build) and the model.
- The small model is English-focused; multilingual tickets need a multilingual model.
- Retrieval quality must be measured (recall@3 on labelled questions) before changing models.
