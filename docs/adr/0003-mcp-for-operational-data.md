# 0003. Expose operational data through an MCP server

- Status: accepted, under review
- Date: 2026-12-16 (records a choice made during the initial build)

## Context

Workers need read access to customers, orders, payments and shipments. That data
belongs to other systems in a real company, so we want one narrow, read-only boundary
in front of it.

## Decision

A FastMCP server (`src/novasupport/mcp_servers/operational_data`) exposes four read-only tools backed by
PostgreSQL. Workers call these tools through an MCP client.

## Alternatives considered

| Option | Why not |
|---|---|
| Workers query PostgreSQL directly | Simplest and fastest, but every worker gets database credentials and the schema leaks everywhere. |
| A REST data service | Equivalent boundary; MCP adds that the same tools can be handed to an LLM agent later. |

## Consequences

- One place owns the queries and the credentials.
- Today deterministic code calls the tools, so we pay MCP's overhead (a new SSE session
  per call) without using its main benefit, letting a model choose tools. Under review:
  either let an agent choose tools with an allow-list, or keep MCP as the integration
  boundary and reuse one session. The SSE transport should move to Streamable HTTP.
