<div align="center">

<img src="https://readme-typing-svg.demolab.com?font=Fira+Code&weight=700&size=32&pause=1000&color=6366F1&center=true&vCenter=true&width=700&lines=NovaSupport;Event-Driven+Multi-Agent+AI;MCP+%2B+RAG+%2B+Kafka+%2B+Claude" alt="Typing SVG" />

<br/>

[![Python](https://img.shields.io/badge/Python-3.12-3776AB?style=for-the-badge&logo=python&logoColor=white)](https://python.org)
[![FastAPI](https://img.shields.io/badge/FastAPI-009688?style=for-the-badge&logo=fastapi&logoColor=white)](https://fastapi.tiangolo.com)
[![Apache Kafka](https://img.shields.io/badge/Kafka-Redpanda-231F20?style=for-the-badge&logo=apachekafka&logoColor=white)](https://redpanda.com)
[![LangGraph](https://img.shields.io/badge/LangGraph-Orchestration-1C3C3C?style=for-the-badge&logo=langchain&logoColor=white)](https://langchain-ai.github.io/langgraph)
[![Claude](https://img.shields.io/badge/Claude-Sonnet_4.6-D97706?style=for-the-badge&logo=anthropic&logoColor=white)](https://anthropic.com)

[![CI](https://github.com/amir-khosravi/NovaSupport/actions/workflows/ci.yml/badge.svg)](https://github.com/amir-khosravi/NovaSupport/actions/workflows/ci.yml)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-336791?style=flat-square&logo=postgresql&logoColor=white)](https://postgresql.org)
[![Redis](https://img.shields.io/badge/Redis-7-DC382D?style=flat-square&logo=redis&logoColor=white)](https://redis.io)
[![Qdrant](https://img.shields.io/badge/Qdrant-Vector_DB-FF4081?style=flat-square&logo=qdrant&logoColor=white)](https://qdrant.tech)
[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?style=flat-square&logo=docker&logoColor=white)](https://docker.com)
[![License](https://img.shields.io/badge/License-MIT-green?style=flat-square)](LICENSE)

<br/>

> **A production-grade agentic AI platform that autonomously resolves e-commerce support tickets**
> using event-driven architecture, LLM reasoning, vector search, and real-time streaming.

<br/>

</div>

---

## 🏗️ System Architecture

```mermaid
graph TB
    Browser["🌐 Browser UI\n(port 8000)"]
    API["⚡ FastAPI\n+ SSE Stream"]
    Redis["🔴 Redis\nPub/Sub"]
    Kafka["📨 Apache Kafka\n(Redpanda)"]
    TW["🧠 Ticket workers ×N\nLangGraph workflow"]
    MCP["🔌 MCP Server\nport 8001"]
    Claude["🤖 Claude\nSonnet 4.6"]
    Qdrant["🔍 Qdrant\nVector DB"]
    PG["🐘 PostgreSQL\nOrders · Checkpoints"]

    Browser -->|"submit ticket"| API
    API -->|"ticket.created"| Kafka
    API <-->|"SSE events"| Redis
    Kafka -->|"consume"| TW
    TW -->|"ticket.completed / ticket.escalated"| Kafka
    TW -->|"checkpoint after every step"| PG
    TW --> MCP & Claude & Qdrant
    TW -->|"step events"| Redis
    MCP --> PG

    style Browser fill:#6366f1,color:#fff
    style API fill:#059669,color:#fff
    style Kafka fill:#1e1e2e,color:#fff
    style TW fill:#7c3aed,color:#fff
    style Claude fill:#d97706,color:#fff
    style Qdrant fill:#e11d48,color:#fff
    style PG fill:#1d4ed8,color:#fff
    style Redis fill:#dc2626,color:#fff
    style MCP fill:#0891b2,color:#fff
```

Kafka sits at the edges: tickets come in, outcomes go out. Inside, each ticket's workflow
runs in one ticket worker, and its state is saved in PostgreSQL after every step, so any
worker can resume any ticket after a crash ([ADR 0008](docs/adr/0008-ticket-workers-with-durable-workflow.md)).

---

## 🔄 Ticket Pipeline

```mermaid
sequenceDiagram
    actor Customer
    participant API as ⚡ FastAPI
    participant Kafka as 📨 Kafka
    participant TW as 🧠 Ticket worker
    participant PG as 🐘 Checkpoints
    participant Claude as 🤖 Claude LLM
    participant MCP as 🔌 MCP / PostgreSQL
    participant Qdrant as 🔍 Qdrant RAG

    Customer->>API: Submit ticket
    API->>Kafka: ticket.created event
    Kafka->>TW: Consume ticket

    TW->>Claude: Classify ticket, extract claims
    Claude-->>TW: category · priority · claims
    TW->>PG: save state

    par Parallel Data Fetch
        TW->>MCP: order
    and
        TW->>MCP: shipment
    and
        TW->>MCP: customer
    and
        TW->>MCP: payment
    end
    TW->>PG: save state

    TW->>Qdrant: Search with the customer's question
    Qdrant-->>TW: Top-3 policy passages

    TW->>TW: Policy rules decide action + refund (no LLM)

    TW->>Claude: Write customer reply
    Claude-->>TW: Personalised response

    TW->>TW: Quality check (reply states the exact refund?)
    TW->>PG: save final state
    TW->>Kafka: ticket.completed / ticket.escalated
    TW-->>API: step events (Redis)
    API-->>Customer: Real-time SSE response
    Note over Kafka,TW: The offset is committed only now. If the worker dies earlier,<br/>another worker resumes from the last saved step.
```

---

## 🤖 Resolution Decision Tree

The LLM classifies the ticket and extracts what the customer claims. The action and the
refund amount are decided by tested Python rules (`src/novasupport/policy/engine.py`,
[ADR 0005](docs/adr/0005-deterministic-policy-engine.md)); money comes only from the database.

```mermaid
flowchart TD
    Start([🎫 Ticket Received]) --> Triage[🎯 LLM Triage\nCategory, priority, claims]
    Triage --> Missing{Required info\nmissing?}
    Missing -->|Yes| Escalate1[⚠️ Escalate\nAsk for details]

    Missing -->|No| Fetch[⚡ Parallel Fetch\nOrder · Shipment · Customer · Payment]
    Fetch --> Owns{Customer owns\nthe order?}
    Owns -->|No| Escalate1
    Owns -->|Yes| RAG[📚 RAG Policy Search\nQdrant semantic search]
    RAG --> S{Injury, legal, fraud\nor asks for a person?}
    S -->|Yes| Escalate2[⚠️ Escalate\nSpecialist team 24h]

    S -->|No| R1{Express, 7+ days late\n+ wants to cancel?}
    R1 -->|Yes| A0[💸 full_refund\norder total]
    R1 -->|No| R2{Express, more than\n3 days late?}
    R2 -->|Yes| A1[💰 refund_shipping_fee\nshipping fee]

    R2 -->|No| R3{Duplicate charge\nreported or billing?}
    R3 -->|Confirmed in\npayment records| A2[🔄 reverse_duplicate_charge\ncharged amount]
    R3 -->|Not confirmed| Escalate2

    R3 -->|No| R4{Damaged or\nwrong item?}
    R4 -->|Yes| A3[📦 send_replacement]
    R4 -->|No| R5{Question or delay\ninside policy?}
    R5 -->|Yes| A4[ℹ️ provide_information]
    R5 -->|No| Escalate2

    A0 & A1 & A2 --> Limit{Refund over\n$500?}
    Limit -->|Yes| Escalate2
    Limit -->|No| Reply
    A3 & A4 --> Reply[✍️ LLM writes the reply]
    Reply --> QC{Quality check\nreply states the amount?}

    QC -->|✅ Pass| Deliver[🎉 Deliver to Customer\nReal-time via SSE]
    QC -->|❌ Fail| Escalate2

    style Start fill:#6366f1,color:#fff
    style Deliver fill:#059669,color:#fff
    style Escalate1 fill:#dc2626,color:#fff
    style Escalate2 fill:#dc2626,color:#fff
    style A0 fill:#d97706,color:#fff
    style A1 fill:#d97706,color:#fff
    style A2 fill:#d97706,color:#fff
    style A3 fill:#d97706,color:#fff
    style A4 fill:#0891b2,color:#fff
```

---

## 📨 Kafka Event Topology

```mermaid
graph LR
    API["⚡ FastAPI"] -->|publish| TC["📥 ticket.created\n12 partitions"]
    TC -->|consume| TW["🧠 Ticket workers"]
    TW -->|publish| DONE["✅ ticket.completed"]
    TW -->|publish| ESC["⚠️ ticket.escalated"]

    style TC fill:#1e1e2e,color:#a6e3a1
    style DONE fill:#1e1e2e,color:#a6e3a1
    style ESC fill:#1e1e2e,color:#f38ba8
```

A ticket that fails processing ends as `failed` in PostgreSQL and is published on
`ticket.escalated`, so a person picks it up. Delivery is at-least-once: consumers of the
outcome topics deduplicate by `workflow_id`.

---

## 🗂️ Project Structure

```
novasupport/
├── src/novasupport/          # The application, one installable package
│   ├── api/                  # FastAPI intake + SSE real-time stream + static UI
│   ├── orchestrator/         # LangGraph workflow, step runners
│   ├── ticket_worker/        # Runs whole workflows with a PostgreSQL checkpointer
│   ├── worker/               # Step handlers (triage, lookups, RAG, reply)
│   ├── agents/               # LLM triage (category + claims) and responder
│   ├── policy/               # Deterministic rules: action and refund amount
│   ├── rag/                  # Chunk, embed (all-MiniLM-L6-v2), index and search Qdrant
│   ├── mcp_servers/          # MCP server and client for PostgreSQL operational data
│   ├── streaming/            # Kafka schemas, producer, consumer
│   ├── persistence/          # Workflow state repository (PostgreSQL)
│   ├── observability/        # Logging + metrics
│   ├── evaluation/           # Offline LLM quality evaluation
│   └── config/               # Settings, read from environment
├── infrastructure/           # Init job, Kafka topics, SQL schema, Prometheus
├── scripts/                  # Data generation, seeding, benchmarks
├── deploy/                   # Kustomize manifests, Terraform for Azure
├── docs/adr/                 # Architecture decision records
└── tests/                    # Unit, integration, evaluation
```

---

## ⚡ Quick Start

### 1 — Start Infrastructure

```bash
docker compose up -d redpanda postgres redis qdrant
```

### 2 — First-time Setup

```bash
python scripts/seed_database.py              # Seed PostgreSQL (20 customers, 50 orders)
python infrastructure/kafka/create_topics.py # Create 7 Kafka topics
python -m novasupport.rag.indexer                        # Index 73 policy chunks into Qdrant
```

### 3 — Launch Services

```bash
# Terminal 1 — MCP Server
python -m novasupport.mcp_servers.operational_data.server

# Terminal 2 — API + UI
uvicorn novasupport.api.main:app --reload

# Terminal 3 — Ticket worker (runs several tickets at once; start more for more throughput)
python -m novasupport.ticket_worker
```

### 4 — Open Browser

| URL | Description |
|-----|-------------|
| `http://localhost:8000` | 🎫 Support ticket UI |
| `http://localhost:8080` | 📊 Kafka topic inspector |

---

## ☸️ Deployment: Kubernetes, Terraform and CI/CD

| Layer | What it does |
|---|---|
| **GitHub Actions CI** | Lint + unit tests → validate Kubernetes and Terraform → build image, Trivy scan, deploy to a temporary kind cluster and check that a submitted ticket reaches a terminal state → push to GHCR |
| **Kubernetes (Kustomize)** | API, autoscaled ticket workers, MCP server and an init Job; probes, PodDisruptionBudget, non-root containers; `local` (kind) and `aks` overlays |
| **Terraform (Azure)** | Resource group, Container Registry, AKS with autoscaling and Container Insights, and a GitHub OIDC identity for passwordless deploys |
| **Deploy to AKS workflow** | Builds, pushes to ACR, applies the `aks` overlay and waits for the rollout |

```bash
make k8s-local-up      # whole platform on a local kind cluster
make k8s-validate      # validate manifests
make tf-validate       # validate Terraform
```

Full guide: **[deploy/README.md](deploy/README.md)**

---

## 🛠️ Tech Stack

| Layer | Technology | Purpose |
|-------|-----------|---------|
| 🤖 AI Reasoning | Claude Sonnet 4.6 | Triage · Resolve · Respond |
| 🧠 Orchestration | LangGraph | Stateful multi-step workflow |
| 🔍 Embeddings | all-MiniLM-L6-v2 | 384-dim policy embeddings |
| 📨 Event Bus | Kafka (Redpanda) | Decoupled agent communication |
| ⚡ API | FastAPI + SSE | Real-time browser streaming |
| 🔌 Data Protocol | MCP | Tool-based PostgreSQL access |
| 🐘 Operational DB | PostgreSQL 16 | Orders · Customers · Payments |
| 🔍 Vector DB | Qdrant 1.9 | Policy RAG (73 chunks) |
| 🔴 Cache | Redis 7 | SSE pub/sub for workflow step events |
| 📊 Monitoring | Prometheus + Grafana | Metrics · Dashboards |

---

<div align="center">

Built with ❤️ using **Claude Sonnet 4.6** · **LangGraph** · **Apache Kafka** · **FastAPI** · **PostgreSQL** · **Qdrant** · **Redis**

⭐ Star this repo if you find it useful!

</div>
