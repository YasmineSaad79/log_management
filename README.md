# Log Ingestion & Query Service

A high-performance structured log ingestion, querying, and aggregation service built with **TypeScript, Node.js, Express, and PostgreSQL**.

The service is designed to handle high-volume log ingestion while keeping the HTTP request path lightweight, persistence asynchronous, and PostgreSQL queries efficient.

The project combines:

* Fast per-entry validation
* A bounded asynchronous ingestion queue
* Batched PostgreSQL persistence using `COPY`
* Monthly PostgreSQL partitioning
* Hot/cold index management
* Cursor-based pagination
* Flexible JSONB attribute filtering
* Time-bucketed log aggregation
* Persistent aggregation rollups
* Configurable retention
* Dockerized deployment and performance benchmarking

---

# Architecture

```text
                        ┌──────────────────────┐
                        │   Client / Benchmark  │
                        └───────────┬──────────┘
                                    │
                                  HTTP
                                    │
                                    ▼
                        ┌──────────────────────┐
                        │     Express API      │
                        │                      │
                        │ GET  /health         │
                        │ POST /logs           │
                        │ GET  /logs            │
                        │ GET  /logs/aggregate  │
                        └───────────┬──────────┘
                                    │
                            Fast validation
                                    │
                                    ▼
                     ┌───────────────────────────┐
                     │   Async Buffer Queue       │
                     │                           │
                     │ • bounded memory          │
                     │ • backpressure             │
                     │ • worker pool              │
                     │ • retries                  │
                     │ • queue metrics            │
                     └─────────────┬─────────────┘
                                   │
                            background workers
                                   │
                                   ▼
                     ┌───────────────────────────┐
                     │      PostgreSQL COPY      │
                     │      batch persistence    │
                     └─────────────┬─────────────┘
                                   │
                                   ▼
                     ┌───────────────────────────┐
                     │         PostgreSQL        │
                     │                           │
                     │ partitioned logs          │
                     │ aggregate rollups         │
                     │ query indexes             │
                     └───────────────────────────┘
```

## Ingestion flow

The HTTP hot path is intentionally kept small:

```text
POST /logs
    ↓
Parse request
    ↓
Validate entries
    ↓
Compact valid entries
    ↓
Queue admission
    ↓
HTTP response
```

The database is not synchronously written from the request handler.

Persistence continues asynchronously:

```text
Queue
  ↓
Worker
  ↓
Batch
  ↓
PostgreSQL COPY
```

This separation reduces the amount of work performed directly on the request path.

---

# Technology Stack

| Component       | Technology                          |
| --------------- | ----------------------------------- |
| Language        | TypeScript                          |
| Runtime         | Node.js                             |
| HTTP framework  | Express                             |
| Database        | PostgreSQL 15                       |
| Database driver | `pg`                                |
| Persistence     | PostgreSQL `COPY FROM STDIN`        |
| Attributes      | PostgreSQL `JSONB`                  |
| Partitioning    | PostgreSQL monthly range partitions |
| Containers      | Docker / Docker Compose             |
| Benchmarking    | TypeScript benchmark runner         |

---

# Core Features

## High-volume ingestion

* Batch ingestion through `POST /logs`
* Single-entry batches are supported
* Per-entry validation
* Partial batch acceptance
* Invalid entries reported by array index
* Bounded in-memory queue
* Background persistence workers
* PostgreSQL `COPY` batching
* Retry handling
* Explicit backpressure

## Log querying

* Exact service filtering
* Exact level filtering
* Time-range filtering
* JSONB attribute equality
* Case-insensitive message search
* Combined filters
* Cursor-based pagination
* Deterministic ordering

## Aggregation

* `1m`, `5m`, `1h`, and `1d` buckets
* Grouping by service
* Grouping by level
* Persistent aggregation rollup
* PostgreSQL as the source of truth

## Storage optimization

* Monthly partitioning by timestamp
* Hot partition optimized for ingestion
* Cold partitions optimized for historical search
* Search indexes enabled only where useful

---

# Data Model

A log entry has the following structure:

```json
{
  "timestamp": "2026-08-11T18:00:00.000Z",
  "level": "error",
  "service": "checkout",
  "message": "payment declined",
  "attributes": {
    "user_id": "42",
    "region": "eu-west",
    "retries": 3
  }
}
```

## Fields

| Field        | Type               | Required | Description                         |
| ------------ | ------------------ | -------: | ----------------------------------- |
| `timestamp`  | ISO 8601 timestamp |      Yes | Time at which the event occurred    |
| `level`      | string             |      Yes | `debug`, `info`, `warn`, or `error` |
| `service`    | string             |      Yes | Service that generated the event    |
| `message`    | string             |      Yes | Human-readable log message          |
| `attributes` | JSON object        |       No | Arbitrary flat metadata             |

Allowed attribute values:

* strings
* numbers
* booleans

Nested objects and arrays are rejected.

---

# Attribute Storage Strategy

Attributes are stored using PostgreSQL `JSONB`.

Example:

```json
{
  "user_id": "42",
  "request_id": "req-123",
  "region": "eu-west",
  "retries": 3
}
```

### Why JSONB?

A logging system receives application-specific metadata that cannot realistically be represented as fixed relational columns.

`JSONB` provides:

* flexible schema
* native PostgreSQL support
* efficient equality queries
* index support
* no schema migration for every new application attribute

The ingestion layer still restricts attributes to a flat primitive-valued object so the stored structure remains predictable.

---

# Async Buffer Queue

The service uses a bounded asynchronous queue between the HTTP layer and PostgreSQL.

The queue manages:

* pending logs
* queued batches
* active writers
* total enqueued logs
* total flushed logs
* failed writes
* dropped/rejected work
* queue utilization

The queue is intentionally bounded to prevent unbounded application memory growth when PostgreSQL cannot keep up with incoming traffic.

The worker pool persists data independently from the HTTP request lifecycle.

---

# PostgreSQL Persistence

PostgreSQL is the **source of truth**.

The persistence pipeline uses PostgreSQL `COPY FROM STDIN` to write large batches efficiently.

For example, instead of issuing thousands of individual inserts:

```text
5,000 logs
   ↓
COPY FROM STDIN
   ↓
one batch persistence operation
```

This reduces SQL statement overhead and database round trips.

---

# Partitioning Strategy

The `logs` table is partitioned by timestamp using monthly range partitions.

Example:

```text
logs
├── logs_y2026m07d01
├── logs_y2026m08d01   ← current / HOT
├── logs_y2026m09d01
└── logs_y2026m10d01
```

The migration process automatically ensures the required partitions exist.

## Why monthly partitions?

Partitioning provides:

* time-range pruning
* smaller indexes per partition
* better locality for recent data
* a cleaner foundation for retention
* reduced amount of data touched by time-based operations

---

# Index Strategy

The index strategy is intentionally different for recent and historical data.

## Timestamp / cursor index

The main ordering index is:

```sql
(timestamp DESC, id DESC)
```

It supports:

* recent log retrieval
* deterministic sorting
* cursor pagination

The `id` is the tie-breaker when multiple logs have the same timestamp.

## Hot partition

The current partition is optimized for write performance.

Heavy GIN search indexes are disabled on the hot partition.

```text
HOT PARTITION
├── timestamp/id index
└── minimal search indexing
```

This reduces index maintenance during sustained ingestion.

## Cold partitions

Historical partitions can have search indexes:

```text
COLD PARTITION
├── timestamp/id index
├── attributes GIN index
└── message search index
```

The resulting trade-off is intentional:

```text
Current data
→ prioritize ingestion

Historical data
→ prioritize search
```

---

# API

All required endpoints are exposed on port `8080`.

---

# `GET /health`

Returns service readiness information.

## Request

```bash
curl http://localhost:8080/health
```

## Example

```json
{
  "status": "healthy",
  "timestamp": "2026-08-13T02:14:34.069Z",
  "metrics": {
    "active_requests": 0,
    "max_requests": 50,
    "queue_utilization_percent": 0,
    "ingestion_queue": {
      "queueSize": 0,
      "totalEnqueued": 0,
      "totalFlushed": 0,
      "totalDropped": 0,
      "activeWriters": 0,
      "isShuttingDown": false
    }
  }
}
```

The endpoint is used as the readiness check for the service.

---

# `POST /logs`

Accepts a batch of structured logs.

## 1. Valid batch

```bash
curl -X POST http://localhost:8080/logs \
  -H "Content-Type: application/json" \
  -d '{
    "logs": [
      {
        "timestamp": "2026-08-11T18:00:00.000Z",
        "level": "error",
        "service": "checkout",
        "message": "payment declined",
        "attributes": {
          "user_id": "42",
          "region": "eu-west",
          "retries": 3
        }
      },
      {
        "timestamp": "2026-08-11T18:00:01.000Z",
        "level": "info",
        "service": "auth",
        "message": "user logged in",
        "attributes": {
          "user_id": "100",
          "region": "eu-west"
        }
      }
    ]
  }'
```

Example response:

```json
{
  "accepted": 2,
  "rejected": []
}
```

---

## 2. Mixed valid/invalid batch

```bash
curl -X POST http://localhost:8080/logs \
  -H "Content-Type: application/json" \
  -d '{
    "logs": [
      {
        "timestamp": "2026-08-11T18:01:00.000Z",
        "level": "info",
        "service": "api",
        "message": "valid log",
        "attributes": {
          "user_id": "1"
        }
      },
      {
        "timestamp": "2026-08-11T18:01:00.000Z",
        "level": "critical",
        "service": "api",
        "message": "invalid level",
        "attributes": {}
      },
      {
        "timestamp": "2026-08-11T18:01:02.000Z",
        "level": "warn",
        "service": "api",
        "message": "another valid log",
        "attributes": {}
      }
    ]
  }'
```

This demonstrates partial batch acceptance.

Expected result:

```text
accepted = 2
rejected = 1
```

The rejected entry includes its original array index and rejection reason.

---

## 3. Completely invalid batch

```bash
curl -X POST http://localhost:8080/logs \
  -H "Content-Type: application/json" \
  -d '{
    "logs": [
      {
        "timestamp": "2026-08-11T18:00:00.000Z",
        "level": "critical",
        "service": "api",
        "message": "invalid"
      }
    ]
  }'
```

When every entry is rejected, the endpoint returns HTTP `400`.

---

# `GET /logs`

All query filters are optional and can be combined.

## Supported parameters

| Parameter    | Description                        | Example                      |
| ------------ | ---------------------------------- | ---------------------------- |
| `service`    | Exact service match                | `service=checkout`           |
| `level`      | Exact level match                  | `level=error`                |
| `since`      | Inclusive start time               | `since=2026-08-11T17:00:00Z` |
| `until`      | Exclusive end time                 | `until=2026-08-11T19:00:00Z` |
| `attr.<key>` | Attribute equality                 | `attr.user_id=42`            |
| `q`          | Case-insensitive message substring | `q=payment`                  |
| `limit`      | Maximum results, up to 1000        | `limit=10`                   |
| `cursor`     | Opaque pagination cursor           | `cursor=...`                 |

Results are ordered by:

```text
timestamp DESC
id DESC
```

---

## 5. Basic query

```bash
curl "http://localhost:8080/logs?limit=10"
```

---

## 6. Filter by service

```bash
curl "http://localhost:8080/logs?service=checkout&limit=10"
```

---

## 7. Filter by level

```bash
curl "http://localhost:8080/logs?level=error&limit=10"
```

---

## 8. Filter by time range

```bash
curl "http://localhost:8080/logs?since=2026-08-11T17:00:00.000Z&until=2026-08-11T19:00:00.000Z&limit=10"
```

---

## 9. Filter by attribute

```bash
curl "http://localhost:8080/logs?attr.user_id=42&limit=10"
```

---

## 10. Search message content

```bash
curl "http://localhost:8080/logs?q=payment&limit=10"
```

---

## 11. Combine multiple filters

```bash
curl "http://localhost:8080/logs?service=checkout&level=error&attr.region=eu-west&q=payment&limit=10"
```

This demonstrates that the filters are composable instead of being mutually exclusive.

---

## 12. Cursor pagination

First request:

```bash
curl "http://localhost:8080/logs?limit=2"
```

Then take the returned `next_cursor` and use it as:

```bash
curl "http://localhost:8080/logs?limit=2&cursor=PASTE_CURSOR_HERE"
```

The cursor is opaque and is not interpreted by the client.

---

## 13. Invalid level

```bash
curl "http://localhost:8080/logs?level=critical"
```

Expected:

```http
400 Bad Request
```

with an error response describing the invalid level.

---

## 14. Invalid limit

```bash
curl "http://localhost:8080/logs?limit=5000"
```

Expected:

```http
400 Bad Request
```

The maximum supported limit is `1000`.

---

# `GET /logs/aggregate`

Returns time-bucketed log counts.

## Required parameters

| Parameter | Description               |
| --------- | ------------------------- |
| `since`   | Inclusive start           |
| `until`   | Exclusive end             |
| `bucket`  | `1m`, `5m`, `1h`, or `1d` |

## Optional parameters

* `service`
* `level`
* `attr.<key>`
* `q`
* `group_by`

---

## 15. Aggregate by time bucket

```bash
curl "http://localhost:8080/logs/aggregate?since=2026-08-11T17:00:00.000Z&until=2026-08-11T19:00:00.000Z&bucket=1h"
```

---

## 16. Group by service

```bash
curl "http://localhost:8080/logs/aggregate?since=2026-08-11T17:00:00.000Z&until=2026-08-11T19:00:00.000Z&bucket=1h&group_by=service"
```

---

## 17. Group by level

```bash
curl "http://localhost:8080/logs/aggregate?since=2026-08-11T17:00:00.000Z&until=2026-08-11T19:00:00.000Z&bucket=1h&group_by=level"
```

---

## 18. Combined aggregation filters

The aggregation endpoint supports the same filtering model as `GET /logs`.

For example:

```bash
curl "http://localhost:8080/logs/aggregate?since=2026-08-11T17:00:00.000Z&until=2026-08-11T19:00:00.000Z&bucket=1h&service=checkout&level=error&attr.region=eu-west&q=payment&group_by=service"
```

Example response:

```json
{
  "buckets": [
    {
      "start": "2026-08-11T17:00:00.000Z",
      "group": "checkout",
      "count": 12
    },
    {
      "start": "2026-08-11T18:00:00.000Z",
      "group": "checkout",
      "count": 18
    }
  ]
}
```

Buckets are returned in ascending order by bucket start time.

---

# Validation Rules

Each entry is validated independently.

## Timestamp

* Required
* Must be valid
* Cannot be more than five minutes in the future

## Level

Allowed values:

```text
debug
info
warn
error
```

## Service

Must be a non-empty string.

## Message

Must be a non-empty string.

## Attributes

Optional flat object.

Allowed value types:

```text
string
number
boolean
```

Nested objects and arrays are rejected.

---

# Cursor Pagination Design

The query order is:

```text
timestamp DESC, id DESC
```

The timestamp provides the primary order.

The ID provides deterministic ordering when multiple logs have identical timestamps.

This makes the cursor stable across pages without relying on large SQL offsets.

---

# Aggregation Design

The project uses a persistent PostgreSQL aggregation rollup.

Conceptually:

```text
                    Raw logs
                       │
                       ▼
                  PostgreSQL
                       │
                       ▼
               Aggregate rollup
                       │
                       ▼
              /logs/aggregate
```

The rollup is derived data.

PostgreSQL remains the authoritative source of log records.

This design allows aggregation to be refreshed independently of the ingestion request path.

---

# Retention

Retention is configurable.

Example:

```env
RETENTION_DAYS=30
```

Monthly partitions make retention more manageable because logs are naturally organized by time.

The retention subsystem is kept separate from the HTTP ingestion path so expiration work does not directly block incoming log requests.

---

# Authentication

Authentication is optional and disabled by default.

```env
AUTH_ENABLED=false
```

When enabled:

```env
AUTH_ENABLED=true
LOADGEN_API_KEY=<key>
```

the service supports:

```http
Authorization: Bearer <key>
```

The health endpoint remains accessible without credentials.

---

# Configuration

The service exposes configuration for:

* database connectivity
* queue sizing
* worker concurrency
* batch size
* retry behavior
* retention
* authentication
* read and write database pools

Example:

```env
PORT=8080
NODE_ENV=production

DATABASE_URL=postgresql://loguser:logpass@postgres:5432/logsdb

RETENTION_DAYS=30

AUTH_ENABLED=false
LOADGEN_API_KEY=

DB_POOL_MIN=10
DB_POOL_MAX=40

READ_POOL_MIN=2
READ_POOL_MAX=5

MAX_BATCH_SIZE=10000

QUEUE_WORKERS=4
QUEUE_DB_BATCH_SIZE=10000
QUEUE_WRITE_RETRIES=5
QUEUE_RETRY_DELAY_MS=100
QUEUE_MAX_PENDING_LOGS=1000000
```

---

# Docker

The complete service starts with:

```bash
docker compose up
```

The application is exposed at:

```text
http://localhost:8080
```

Inside the Docker network, the application connects to:

```text
postgres:5432
```

Database migrations are applied automatically during application startup.

---

# Resource Limits

The deployment is designed around the project constraints:

```text
Application:
  CPU:    0.5
  Memory: 256 MB

PostgreSQL:
  CPU:    1.0
  Memory: 1 GB
```

Because the application is CPU- and memory-constrained, the project prioritizes keeping the HTTP hot path lightweight and moving expensive persistence work into background batches.

---

# Performance Benchmark

The repository includes:

```text
benchmarks/performance-benchmark.ts
```

Run:

```bash
npm run bench:performance
```

The benchmark measures:

* number of requests
* accepted logs
* rejected logs
* retry attempts
* average request latency
* P50 latency
* P95 latency
* P99 latency
* requests/sec
* logs/sec
* PostgreSQL persistence throughput
* end-to-end throughput
* aggregation latency
* aggregation bucket count

It also verifies the number of records actually persisted in PostgreSQL.

This makes the benchmark more meaningful than measuring HTTP responses alone.

---

# Docker-Network Benchmark

The benchmark can run inside the same Docker network as the application.

The benchmark communicates with:

```text
http://app:8080
```

instead of using the host's `localhost:8080`.

Run:

```bash
docker compose --profile bench run --rm bench
```

Example:

```bash
TOTAL_LOGS=1000000 \
BATCH_SIZE=5000 \
CONCURRENCY=2 \
docker compose --profile bench run --rm bench
```

---

# Measured Performance

A measured Docker-network benchmark was run with:

```text
Dataset:        100,000 logs
Batch size:     5,000
Concurrency:    1
```

Observed results:

```text
HTTP throughput:        10,859 logs/sec
PostgreSQL throughput:  211,930 logs/sec
End-to-end throughput:  10,329 logs/sec

HTTP retries:            0
Rejected logs:           0
Persisted:               100,000 / 100,000

Aggregation latency:     148.55 ms
Aggregation target:      PASS
```

The results show that PostgreSQL batch persistence is capable of substantially higher throughput than the synchronous HTTP ingestion layer under the tested configuration.

The main performance focus therefore shifted toward the application-side hot path rather than PostgreSQL `COPY` throughput.

---

# Performance Bottlenecks

The benchmark helped isolate the major performance boundary.

```text
HTTP ingestion
      ↓
~10.9k logs/sec
```

versus:

```text
PostgreSQL persistence
      ↓
~211.9k logs/sec
```

This suggests the application layer is the limiting factor in the tested scenario.

Potential contributors include:

* JSON serialization/deserialization
* object creation
* per-entry validation
* HTTP concurrency
* Node.js event-loop pressure
* queue operations
* application memory pressure
* background tasks competing for the application's CPU budget

This separation is useful because it prevents assuming that every performance issue is a PostgreSQL issue.

---

# Engineering Optimizations

### Fast validation

Validation is implemented as a lightweight hot-path operation.

### Bounded queue

The queue prevents unbounded memory growth.

### PostgreSQL COPY

Persistence is batch-oriented instead of row-oriented.

### Monthly partitions

Time-based data is physically separated by month.

### Hot/cold indexing

Current data prioritizes ingestion performance; historical data can prioritize search.

### Cursor pagination

The API avoids deep offset pagination.

### Persistent aggregation rollup

Repeated aggregate reads can use derived counts rather than recomputing the entire dataset every time.

---

# Project Structure

```text
log-ser/
├── benchmarks/
│   └── performance-benchmark.ts
│
├── src/
│   ├── config/
│   ├── db/
│   │   ├── connection/
│   │   ├── migrations/
│   │   ├── populate-aggregates/
│   │   └── schema/
│   │
│   ├── ingestion/
│   │   └── fast-validator
│   │
│   ├── middleware/
│   ├── repositories/
│   │   └── log-repository
│   │
│   ├── routes/
│   │   └── logs
│   │
│   ├── services/
│   │   └── async-buffer-queue
│   │
│   └── index.ts
│
├── Dockerfile
├── Dockerfile.benchmark
├── docker-compose.yml
├── package.json
└── README.md
```

The code follows a clear separation:

```text
Routes
   ↓
Validation
   ↓
Services / Queue
   ↓
Repositories
   ↓
PostgreSQL
```

---

# Reliability

The system includes:

* startup database checks
* automatic migrations
* bounded queue capacity
* explicit backpressure
* per-entry validation
* retryable persistence failures
* deterministic pagination
* graceful shutdown
* PostgreSQL persistence verification

The queue provides a controlled buffer between incoming traffic and database throughput rather than allowing unlimited in-memory growth.

---

# Security

All user-provided query values are handled through parameterized PostgreSQL queries.

Dynamic query behavior is restricted to supported filters and known aggregation values.

The API does not accept arbitrary SQL fragments.

---

# Known Limitations

* HTTP throughput is sensitive to the application's CPU and memory limits.
* Higher concurrency can expose application-side bottlenecks before PostgreSQL reaches its persistence capacity.
* Expensive search indexes are intentionally disabled on the current hot partition.
* Aggregate refresh and ingestion must be coordinated carefully under sustained load.
* Benchmark numbers depend on host hardware and Docker/WSL resource availability.
* Further HTTP hot-path optimization is required to consistently exceed the higher throughput targets under increased concurrency.

---

# Demo

A complete walkthrough can be demonstrated using the following sequence.

## 1. Start the service

```bash
docker compose up -d
```

## 2. Check health

```bash
curl http://localhost:8080/health
```

## 3. Ingest logs

Use the valid batch example from [POST /logs](#post-logs).

## 4. Demonstrate validation

Use the mixed valid/invalid batch example.

## 5. Query logs

```bash
curl "http://localhost:8080/logs?service=checkout&level=error&limit=10"
```

## 6. Demonstrate pagination

```bash
curl "http://localhost:8080/logs?limit=2"
```

Then:

```bash
curl "http://localhost:8080/logs?limit=2&cursor=PASTE_CURSOR_HERE"
```

## 7. Demonstrate aggregation

```bash
curl "http://localhost:8080/logs/aggregate?since=2026-08-11T17:00:00.000Z&until=2026-08-11T19:00:00.000Z&bucket=1h&group_by=service"
```

## 8. Run the benchmark

```bash
TOTAL_LOGS=1000000 \
BATCH_SIZE=5000 \
CONCURRENCY=2 \
docker compose --profile bench run --rm bench
```

---

# Engineering Trade-offs

## JSONB vs fixed columns

**Decision:** JSONB.

**Reason:** log attributes are application-specific and dynamic.

**Trade-off:** attribute queries require appropriate JSONB indexing.

## Synchronous writes vs asynchronous persistence

**Decision:** asynchronous queue + background persistence.

**Reason:** database latency should not dominate the HTTP request path.

**Trade-off:** accepted logs can remain temporarily buffered before persistence.

## Row inserts vs COPY

**Decision:** PostgreSQL `COPY`.

**Reason:** lower per-row overhead and fewer database round trips.

**Trade-off:** persistence becomes batch-oriented.

## Single global index strategy vs hot/cold indexing

**Decision:** hot/cold strategy.

**Reason:** search indexes are expensive to maintain during heavy ingestion.

**Trade-off:** newest data intentionally has fewer search indexes.

## Offset pagination vs cursor pagination

**Decision:** cursor pagination.

**Reason:** stable deterministic ordering without increasingly expensive offsets.

**Trade-off:** clients must treat cursors as opaque state.

---

# Design Philosophy

The project is built around one principle:

> **Keep the ingestion path cheap, batch expensive work, and make PostgreSQL indexes match the workload instead of indexing everything indiscriminately.**

The architecture therefore separates:

```text
HTTP ingestion
      ↓
validation
      ↓
queue
      ↓
batched persistence
      ↓
query / aggregation
```

This makes the system easier to reason about, easier to benchmark, and easier to optimize when a bottleneck appears.
