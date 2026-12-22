# NEUROGRID Architecture Overview

## Implemented (Milestones 1–3B)

- **Monorepo Layout:** `backend/`, `frontend/`, `docs/`, `scripts/`
- **Backend Core (`backend/app/core/`):**
  - FastAPI application factory (`main.py`), Pydantic Settings (`config.py`), structured JSON logging (`logging.py`), centralized exception handlers (`exceptions.py`)
  - Async SQLAlchemy 2.x + `asyncpg` Neon PostgreSQL engine & pooling (`database.py`)
  - Async Kafka `AIOKafkaProducer` / `AIOKafkaConsumer` factory with `SASL_SSL` (`kafka.py`)
  - Async Redis `ConnectionPool` / `RedisManager` supporting `redis://` and `rediss://` TLS (`redis.py`)
  - Async Elasticsearch `AsyncElasticsearch` / `ElasticsearchManager` supporting HTTPS, API-key, and basic auth (`elasticsearch.py`)
  - Health endpoints: `GET /health`, `GET /api/v1/health`, `GET /api/v1/health/database`, `GET /api/v1/health/kafka`, `GET /api/v1/health/redis`, `GET /api/v1/health/elasticsearch`
- **Persistence (`backend/app/models/` & `backend/alembic/`):**
  - Revision `20261220_0001` (Applied to Neon): `agents`, `tasks`, `workflows`, `agent_executions`
  - Revision `20261220_0002` (Generated, Pending Review/Apply): `outbox_events`, `processed_events`
- **Event-Driven Backbone (`backend/app/events/`, `backend/app/workers/`, `backend/app/services/`):**
  - Versioned Pydantic v2 event contracts (`EventEnvelope` v1.0) for `task.created`, `task.dispatched`, `agent.task.assigned`, `agent.execution.started`, `agent.execution.completed`, `agent.execution.failed`, `task.progress.updated`, `task.completed`, `task.failed`
  - Transactional Outbox (`OutboxRepository`, `OutboxRelayService`) with `FOR UPDATE SKIP LOCKED`
  - Consumer deduplication (`ProcessedEventRepository` composite PK `(event_id, consumer_group)`)
  - Manual-commit `BaseKafkaWorker`, `OrchestratorWorker`, `AgentWorker` (with `AgentExecutor` interface & role/ID routing), `RetrySchedulerWorker` (exponential backoff with jitter via `events.retry`), and DLQ routing (`events.dlq`)
- **Frontend (`frontend/`):**
  - Next.js App Router + TypeScript shell (`src/app/page.tsx`)

## Topic Naming Convention

Logical topics are prefixed by `KAFKA_TOPIC_PREFIX` (default `neurogrid`):
- `<prefix>.task.events`
- `<prefix>.agent.executions`
- `<prefix>.task.results`
- `<prefix>.events.retry`
- `<prefix>.events.dlq`

## Redis vs. Kafka Role Distinction

- **Kafka (`ntail`):** Durable, ordered, replayable event backbone for task orchestration, worker execution, retries, and DLQ—backed by Neon PostgreSQL's transactional outbox (`outbox_events`) and deduplication (`processed_events`).
- **Redis (Milestones 4B.1–4B.5):** Ephemeral, low-latency layer for TTL-bounded execution state (`RedisStateService`), cache-aside Agent/Workflow config caching (`RedisCacheService`, 300s default TTL), lease-based distributed locks (`RedisLockService` using `SET NX PX` + Lua token-verified release/renewal), and best-effort Pub/Sub event fanout (`RedisPubSubService` on `<prefix>:events:<channel>`) for future Strawberry GraphQL real-time subscriptions. Redis does not replace PostgreSQL or Kafka.

- **Search & Audit (Milestones 5A–5C, 20A–20D):** Elastic Cloud Elasticsearch `9.6.0` (`ElasticsearchManager`, `ElasticsearchIndexService` for `neurogrid-findings-v1` / `neurogrid-evidence-v1`, and `ElasticsearchVectorService` for `neurogrid-findings-vectors-v1` with `1536`-dim cosine kNN & hybrid search via `GeminiProvider` `gemini-embedding-001`). Wired into `EngineAgentExecutor` (capability-gated, `task_id`-scoped retrieval and deterministic best-effort projection) and `CollaborationService` while Neon PostgreSQL remains the permanent source of truth.
- **AI Model Providers & Agent Framework (Milestones 6A–6C, 12–13):** Provider-independent `BaseLLMProvider`, `GeminiProvider` (`gemini-flash-lite-latest` + `gemini-embedding-001`), `OpenAICompatibleProvider`, `ProviderRegistry`, `ProviderEmbeddingAdapter`, `CapabilityRegistry`, `AgentDefinition`, `AgentEngine` (`32,000`-char prompt bounding), and capability-gated `ToolRegistry` / `ToolExecutor` (`backend/app/agents/`).
- **Workflow Orchestration, Runtime & Collaboration (Milestones 7A–7C):** DAG validation (`WorkflowValidator`), deterministic concurrency-bounded `WorkflowPlanner`, `WorkflowCoordinator`, `EngineAgentExecutor`, `EvidenceEvaluator` (claim-to-evidence provenance, contradiction tracking, ES retrieval fallback), and `CollaborationService` (peer review, self-review prevention, bounded rounds/revisions, coordinator-routed revisions) (`backend/app/orchestration/`).
- **GraphQL API (Milestone 8):** Strawberry GraphQL mounted at `/graphql` (`backend/app/graphql/`) with dev-only GraphiQL IDE, request-scoped `NeurogridGraphQLContext` (reusing existing Neon sessions, `WorkflowCoordinator`, and `CollaborationService`), bounded pagination (`default=20`, `max=100`), query depth (`GRAPHQL_MAX_QUERY_DEPTH=8`) and alias (`GRAPHQL_MAX_ALIASES=10`) limits, production introspection blocking, secret redaction, centralized safe error mapping, and best-effort Redis Pub/Sub subscriptions (`taskUpdates`, `executionUpdates`, `workflowUpdates`, `collaborationUpdates`).

### GraphQL Usage & Security Notes

- **Endpoint:** `POST /graphql` (HTTP queries/mutations) and `WS /graphql` (subscriptions).
- **Authentication Limitation:** Full multi-user authentication and per-user ownership RBAC are **not yet implemented** and not production-ready for multi-tenant deployments. Local development access is explicitly controlled by `GRAPHQL_ALLOW_UNAUTHENTICATED_DEV=true` in `development`/`test` environments, while `GRAPHQL_ADMIN_API_KEY` (`X-API-Key` or `Authorization: Bearer`) protects mutations/subscriptions when configured or outside dev mode. Client-supplied user IDs are never trusted.
- **Error Handling & Redaction:** Sensitive keys (`api_key`, `password`, `token`, `secret`, `database_url`, etc.) are redacted in GraphQL outputs and rejected in agent/workflow inputs; internal SQLAlchemy/runtime exceptions are logged server-side with `correlation_id` and mapped to safe `GraphQLErrorDetail` messages.
- **Kafka vs. Redis Pub/Sub:** Kafka + Neon transactional outbox remain the durable event backbone; GraphQL subscriptions use Redis Pub/Sub strictly for best-effort real-time fanout and do not guarantee delivery.

#### Copy-Paste GraphQL Examples

```graphql
# Query paginated agents
query ListAgents {
  agents(activeOnly: true, pagination: { offset: 0, limit: 20 }) {
    items { id name role modelProvider modelName isActive }
    pageInfo { offset limit totalCount hasNextPage }
  }
}

# Start a workflow (enqueues root steps via transactional outbox)
mutation StartWorkflow {
  startWorkflow(input: {
    workflowId: "00000000-0000-0000-0000-000000000001"
    taskTitle: "Evaluate system reliability"
    priority: 7
  }) {
    success
    message
    task { id status }
    executionPlan { totalSteps orderedStepIds }
  }
}

# Subscribe to real-time task progress (best-effort Redis Pub/Sub)
subscription WatchTask {
  taskUpdates(taskId: "00000000-0000-0000-0000-000000000002") {
    eventId
    eventType
    taskId
    timestamp
    payload
  }
}
```

- **Frontend Application (Milestone 9):** Next.js 15 + React 19 + TypeScript App Router (`frontend/src/`):
  - **GraphQL Client (`frontend/src/lib/graphql/`):** Typed HTTP (`executeGraphQL`) and WebSocket (`subscribeGraphQL` via `graphql-ws`) client targeting `/graphql`, with explicit error categorization (`network_unavailable`, `http_error`, `graphql_error`) and zero client-side secrets.
  - **UI System (`frontend/src/components/`):** Responsive `AppShell` with collapsible sidebar, topbar breadcrumbs, dark/light `ThemeProvider`, `ToastProvider`, `Modal`, `ConfirmDialog`, `StatusBadge`, `LoadingSkeleton`, `EmptyState`, and `ErrorBanner`.
  - **Pages (`frontend/src/app/`):** Overview (`/`), Agents (`/agents`), Workflows (`/workflows`), Executions (`/executions` with `taskUpdates`/`executionUpdates` subscriptions), Collaboration (`/collaboration`), Print-friendly Reports (`/reports`), System Health (`/health`), and Settings (`/settings`).

## Planned (Future Milestones)

- **Production Multi-User Auth & Live E2E Validation:** Multi-user authentication/RBAC and full live validation across Neon, Kafka, Redis, Elasticsearch, and LLM providers

> **Infrastructure Note:** All stateful services (Neon PostgreSQL, Kafka, Redis, Elasticsearch) are cloud-managed. Docker and Docker Compose are intentionally not used.
