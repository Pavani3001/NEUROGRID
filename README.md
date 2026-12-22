# NEUROGRID — Collaborative Multi-Agent AI Execution Platform

NEUROGRID is a configurable multi-agent AI execution platform where users can create tasks, configure specialized AI agents, define workflows, and monitor agents collaborating to complete complex tasks.

## Demo Video

- Watch the NEUROGRID demo on YouTube: https://youtu.be/IvFBEQMiZN8

## Current Milestone Status

**Project Implementation & Live Cloud Integration Complete (Milestone 20D Verified)**

### Implemented & Verified Features
- Monorepo structure (`backend/`, `frontend/`, `docs/`, `scripts/`)
- FastAPI backend foundation with Pydantic Settings, structured JSON logging, bounded in-memory `RateLimitMiddleware`, and centralized exception handling
- Neon PostgreSQL async integration (`agents`, `tasks`, `workflows`, `agent_executions`, `outbox_events`, `processed_events` migrated to `20261220_0002`)
- Versioned Pydantic v2 Kafka event contracts (`app/events/`), `aiokafka` `SASL_SSL` producer/consumer infrastructure (`app/core/kafka.py`)
- Transactional outbox (`OutboxRelayService`), consumer deduplication (`ProcessedEventRepository`), manual-commit `OrchestratorWorker`, `AgentWorker` (`EngineAgentExecutor`), `RetrySchedulerWorker`, and DLQ
- Upstash Redis async connection manager (`app/core/redis.py`), `RedisStateService`, `RedisCacheService`, `RedisLockService`, and `RedisPubSubService`
- Elastic Cloud Elasticsearch `9.6.0` client manager (`app/core/elasticsearch.py`), `ElasticsearchIndexService` (`neurogrid-findings-v1`, `neurogrid-evidence-v1`), and `ElasticsearchVectorService` (`neurogrid-findings-vectors-v1`, `1536`-dim cosine kNN & hybrid search) wired into `EngineAgentExecutor` and `CollaborationService`
- Provider-independent AI model layer (`app/agents/providers/` with `GeminiProvider` using `gemini-flash-lite-latest` + `gemini-embedding-001` at `1536` dims and `OpenAICompatibleProvider`), configurable agent framework (`AgentDefinition`, `CapabilityRegistry`, `AgentEngine`, `EngineAgentExecutor`), and capability-gated tool framework (`ToolRegistry`, `ToolExecutor`, `TextAnalysisTool`, `JsonExtractionTool`, AST-restricted `CalculatorTool`)
- Workflow orchestration, runtime & collaboration (`app/orchestration/`: `WorkflowValidator`, `WorkflowPlanner`, `WorkflowCoordinator`, `EvidenceEvaluator`, `CollaborationService` with bounded rounds/revisions and self-review prevention)
- Strawberry GraphQL API (`app/graphql/` mounted at `/graphql` with dev-only GraphiQL IDE, queries, mutations, Redis Pub/Sub subscriptions, query depth/alias limits, `session_lock`, and secret redaction)
- Health endpoints (`GET /health`, `GET /api/v1/health`, `GET /api/v1/health/database`, `GET /api/v1/health/kafka`, `GET /api/v1/health/redis`, `GET /api/v1/health/elasticsearch`)
- Next.js 15 + TypeScript App Router frontend (`frontend/`) integrated with `/graphql` (Overview, Agents, Workflows, Executions with live `graphql-ws` subscriptions, Collaboration, Reports, System Health, Settings)

### Remaining Production Gaps
- Production multi-user authentication (JWT/OAuth2) and per-user ownership RBAC are **not yet implemented** (dev access relies on `GRAPHQL_ALLOW_UNAUTHENTICATED_DEV=true`; secrets are never placed in `NEXT_PUBLIC_` variables).
- Interactive Chrome browser automation was not run because Chrome remote debugging (`DevToolsActivePort`) was not active on the host (frontend routes, Vitest, ESLint, TypeScript, and `next build` all passed).

---

## Technology Stack

- **Backend:** Python 3.12, FastAPI, Uvicorn, Pydantic Settings, Strawberry GraphQL
- **Frontend:** Next.js 15, React 19, TypeScript, App Router, `graphql-ws`
- **Infrastructure (Cloud-Managed — No Docker):**
  - Neon PostgreSQL (SQLAlchemy 2.x async + Alembic)
  - Cloud-managed Apache Kafka (`aiokafka`, `SASL_SSL`, transactional outbox)
  - Cloud-managed Redis (`redis.asyncio`, state/cache/locks/PubSub)
  - Cloud-managed Elasticsearch (`9.6.0`, full-text + `1536`-dim cosine kNN vector search)
  - AI Model Providers (`GeminiProvider` and `OpenAICompatibleProvider`)

---

## Architecture Overview

See [docs/architecture.md](docs/architecture.md) for the full breakdown of implemented vs. planned modules.

```text
Elastic/ (NEUROGRID repository root)
├── backend/
│   ├── app/
│   │   ├── api/        # HTTP routes (health endpoints)
│   │   ├── agents/     # AI providers, AgentEngine, tools, EngineAgentExecutor
│   │   ├── core/       # Config, logging, DB, Kafka, Redis, Elasticsearch
│   │   ├── events/     # Versioned Kafka event schemas & topics
│   │   ├── graphql/    # Strawberry GraphQL schema, queries, mutations, subscriptions
│   │   ├── models/     # Neon PostgreSQL SQLAlchemy models
│   │   ├── orchestration/ # DAG validator, planner, coordinator, collaboration
│   │   ├── repositories/  # Async database repositories
│   │   ├── services/   # Domain, Redis, Elasticsearch, and outbox relay services
│   │   ├── workers/    # Kafka async workers (relay, orchestrator, agent, retry)
│   │   └── main.py     # FastAPI entry point
│   ├── tests/          # Pytest suite (implemented)
│   └── requirements.txt
├── frontend/           # Next.js + TypeScript App Router (implemented)
├── docs/               # Architecture documentation
├── scripts/            # Verification helper scripts
├── .env.example        # Environment variable template
└── .gitignore
```

---

## Prerequisites

- **Python:** 3.12.x (`python` on `PATH`; do not use Python 3.14)
- **Node.js:** 20.x LTS & **npm:** 10.x
- **Git:** 2.x

---

## Backend Setup Instructions

```powershell
# From the repository root
python -m venv backend\.venv
.\backend\.venv\Scripts\python.exe -m pip install --upgrade pip
.\backend\.venv\Scripts\pip.exe install -r backend\requirements.txt
```

Copy `.env.example` to `.env` if you want to customize local development settings (never commit `.env`).

---

## Frontend Setup Instructions

```powershell
cd frontend
npm install
```

---

## Development Commands

### Start Backend (FastAPI + Uvicorn)
```powershell
cd backend
.\.venv\Scripts\uvicorn.exe app.main:app --reload --host 127.0.0.1 --port 8001
```

### Start Frontend (Next.js)
```powershell
cd frontend
npm run dev
```

### Start Kafka Workers (Separate Process — Windows)
```powershell
cd backend
.\.venv\Scripts\python.exe -m app.workers.runner --worker all
```
*(Requires `KAFKA_BOOTSTRAP_SERVERS` and `DATABASE_URL` configured in `.env`, plus topics pre-created on your managed Kafka cluster.)*

### Cloud Kafka Setup & Cost Avoidance
- **Required Env Vars:** `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_API_KEY`, `KAFKA_API_SECRET`, `KAFKA_SECURITY_PROTOCOL` (`SASL_SSL`), `KAFKA_SASL_MECHANISM` (`SCRAM-SHA-256` or `PLAIN`), `KAFKA_TOPIC_PREFIX` (`neurogrid`), `KAFKA_CONSUMER_GROUP`, `KAFKA_MAX_RETRIES`.
- **Pre-create Topics (do not rely on auto-creation):** Create `<prefix>.task.events`, `<prefix>.agent.executions`, `<prefix>.task.results`, `<prefix>.events.retry`, and `<prefix>.events.dlq` in your cloud broker console (e.g., Redpanda Serverless or Confluent Cloud) with 1–3 partitions in dev.
- **Avoiding Unexpected Charges:** Use small partition counts (1–3) in development, set short retention (3–7 days), stop local worker processes when idle, and delete/pause trial clusters before the 30-day free credit expires.

### Run Tests & Checks
```powershell
# Backend mocked unit tests
.\backend\.venv\Scripts\python.exe -m pytest backend\tests -m "not live_db and not live_kafka" -v

# Frontend checks (from frontend/)
cd frontend
npm run lint
npm run typecheck
npm run test
npm run build
```

### Frontend Environment Configuration
Copy `frontend/.env.example` to `frontend/.env.local` if customizing endpoints (non-secret URLs only; never put `GRAPHQL_ADMIN_API_KEY` or cloud secrets in `NEXT_PUBLIC_` variables):
- `NEXT_PUBLIC_GRAPHQL_HTTP_URL=http://127.0.0.1:8001/graphql`
- `NEXT_PUBLIC_GRAPHQL_WS_URL=ws://127.0.0.1:8001/graphql`
