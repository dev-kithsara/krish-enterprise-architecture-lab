# Enterprise Cloud & Event-Driven Order Architecture Lab

![TypeScript](https://img.shields.io/badge/TypeScript-5.x-3178C6?style=flat-square&logo=typescript&logoColor=white)
![NestJS](https://img.shields.io/badge/NestJS-Microservices-E0234E?style=flat-square&logo=nestjs&logoColor=white)
![AWS Lambda](https://img.shields.io/badge/AWS-Lambda_%26_API_Gateway-FF9900?style=flat-square&logo=amazonaws&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache_Kafka-KRaft_3.9-231F20?style=flat-square&logo=apachekafka&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-Cache--Aside-DC382D?style=flat-square&logo=redis&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?style=flat-square&logo=postgresql&logoColor=white)
![GitHub Actions](https://img.shields.io/badge/GitOps-Keyless_OIDC-2088FF?style=flat-square&logo=githubactions&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?style=flat-square&logo=docker&logoColor=white)

> **Industry-Supervised Architecture Project — Deep Root Series**  
> Completed as part of **IS3221: Contemporary Topics in Software Development** at the **University of Colombo School of Computing (UCSC)**, under the industry supervision and guest mentorship of **Krishantha Dinesh** _(Chief Architect, Brandix Digital)_.

---

## Executive Summary

Production architectures are rarely designed once and frozen—they **evolve in response to measurable bottlenecks and failure modes**.

This repository demonstrates the end-to-end engineering of a distributed e-commerce order and inventory platform across two integrated parts:

1. **Part 1 — Serverless Cloud & Keyless GitOps (AWS):** A serverless Foreign Exchange (FX) Rate API deployed on AWS Lambda (`arm64` Graviton) and API Gateway, automated via a **zero-secret GitHub Actions OIDC pipeline** and CloudFormation IaC.
2. **Part 2 — Evolutionary Microservices Architecture (Stages 1 → 4):** A multi-currency order processing system (`order-service` + `inventory-service` in NestJS) iteratively refactored across four architectural stages—**Synchronous HTTP → Redis Cache-Aside → Event-Driven Kafka → Transactional Outbox**—with quantitative load benchmarking (`p50`/`p95`/`p99` latency, throughput) and deliberate fault-injection ("break-it") testing at every stage.

---

## Core System Design & Architecture Competencies Demonstrated

| Architectural Pillar                   | Production Patterns & Concepts Implemented                                                                                                                                                                                                                                                                                      |
| :------------------------------------- | :------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| **Cloud & DevOps / GitOps**            | AWS Lambda (`nodejs24.x`, `arm64` Graviton), HTTP API Gateway, CloudFormation IaC, keyless GitHub Actions CI/CD using **AWS IAM OIDC** (`sub`-scoped trust policy), zero long-lived access keys, automated smoke tests, and clean teardown hygiene.                                                                             |
| **Microservices & Resilience**         | Independent NestJS services (`order-service`, `inventory-service`, `fx-rate-service`), **Database-per-Service** isolation (`orders` and `inventory` DBs), explicit HTTP timeouts (`AbortSignal.timeout`), graceful shutdown hooks, and fault isolation.                                                                         |
| **Caching Engineering**                | **Redis Cache-Aside** pattern with configurable TTL, cold vs. warm cache benchmarking, real-world **Cache Stampede** observation under concurrency, and **Graceful Degradation** (fail-fast `enableOfflineQueue: false` + automatic API fallback on Redis outage).                                                              |
| **Event-Driven Architecture**          | **Apache Kafka (KRaft mode)** without ZooKeeper, explicit multi-partition topic management (3 partitions), **order-preserving partitioning** (`key = orderId`), consumer groups, horizontal consumer scaling, and asynchronous `202 Accepted` workflows.                                                                        |
| **Data Consistency & Reliability**     | Reproducing and solving the **Dual-Write Problem** via the **Transactional Outbox Pattern**, atomic SQL stock reservation (`UPDATE ... WHERE available >= $2`), polling relay with **`FOR UPDATE SKIP LOCKED`**, **At-Least-Once Delivery**, and **Idempotent Consumers** (`ON CONFLICT DO NOTHING` on `order_id` primary key). |
| **Performance & Engineering Judgment** | Systematic load testing (200 concurrent requests), percentile latency analysis (`p50`/`p95`/`p99`/`max`), bottleneck identification, chaos/outage drills, and trade-off documentation via an **Architecture Decision Record (ADR)**.                                                                                            |

---

## System Architecture Overview

```text
                       ┌────────────────── AWS (us-west-1) ──────────────────┐
   GitHub Actions ─────┼─► IAM OIDC Role (No Stored Keys) ─► CloudFormation  │
   (GitOps on main)    │   API Gateway (HTTP API) ─► Lambda (fx-rate-service)│
                       └──────────────────────────▲──────────────────────────┘
                                                  │ HTTPS (or local dev :4000)
  ┌────────┐   HTTP   ┌───────────────────────────┴──────┐
  │ Client ├─────────►│       order-service (:3000)      │◄────► Redis (:6379)
  └────────┘          │  • Pricing via FX API / Cache    │       [Stage 2+: Cache-Aside]
                      │  • Order Persistence (orders DB) │
                      │  • Outbox Relay [Stage 4]        │
                      └──────┬───────────────────┬───────┘
                             │                   │
       Stage 1–2: Sync HTTP  │                   │  Stage 3–4: Async Events
       (Tightly Coupled)     ▼                   ▼  (Decoupled via Kafka :9092)
                      ┌──────────────────────────────────┐
                      │     inventory-service (:3001)    │
                      │  • Atomic Stock Reservation      │
                      │  • Idempotent Consumer (PK)      │
                      │  • Stock DB (inventory DB)       │
                      └──────────────────────────────────┘
```

---

## Architectural Evolution (Stages 1 to 4)

### Part 1: Serverless FX Rate Service & Keyless GitOps (`fx-rate-service/`, `infra/`)

- **Serverless API:** Exposes `/health`, `/rates`, and `/rates/{pair}` using TypeScript bundled with `serverless-esbuild` on AWS Lambda (`arm64`).
- **Zero-Secret CI/CD:** GitHub Actions exchanges a short-lived OIDC JWT for temporary AWS STS credentials via a CloudFormation-provisioned IAM role restricted strictly to `repo:dev-kithsara/krish-enterprise-architecture-lab:ref:refs/heads/main`.
- **Verified GitOps Loop:** Bumping `SERVICE_VERSION` from `1.0.0` to `1.1.0` and pushing to `main` automatically built, deployed, and smoke-tested the live AWS endpoint with zero manual console intervention.

### Part 2: Order & Inventory System (`order-lab/`)

1. **Stage 1 — Synchronous HTTP Baseline**
   - `order-service` calls FX API → calls `inventory-service` over HTTP → writes to Postgres → returns `201 Created`.
   - _Measured Problem:_ End-to-end latency is the sum of every downstream call (`fxMs + inventoryMs + dbMs`). Any slowdown or outage in inventory immediately degrades or breaks order intake (`503 Service Unavailable`).
2. **Stage 2 — Redis Cache-Aside**
   - Introduced Redis (`ioredis`) in front of the FX API with a 30s TTL.
   - _Measured Outcome:_ Eliminated **100% of FX API calls** on warm cache (`150 → 0` calls) and cut median latency from `343 ms` to `219 ms`, while exposing two key insights: **cache stampede** on cold start (`7` concurrent API calls for `3` non-USD currencies) and the remaining `200 ms` synchronous inventory bottleneck.
   - _Resilience:_ Configured fail-fast Redis clients so orders gracefully fall back to the live FX API during a Redis outage.
3. **Stage 3 — Event-Driven Architecture with Apache Kafka**
   - Replaced synchronous HTTP calls to inventory with Kafka topics (`orders.placed` and `inventory.results`, 3 partitions each).
   - `order-service` persists orders as `PENDING`, publishes `OrderPlaced`, and responds immediately with **`202 Accepted`**.
   - _Deliberate Failure Mode:_ Stopping Kafka exposed the **Dual-Write Problem**—Postgres committed the `PENDING` order while Kafka publication failed, leaving orphaned orders stuck in `PENDING` permanently.
4. **Stage 4 — Transactional Outbox Pattern**
   - Wrote both the `orders` row and the `outbox` event row inside a **single PostgreSQL ACID transaction**.
   - Added a background `OutboxRelay` polling every `500 ms` using `SELECT ... FOR UPDATE SKIP LOCKED` to publish events safely to Kafka and mark `published_at`.
   - _Reliability Proof:_ Orders survive complete Kafka outages without event loss, and replaying all outbox events (`at-least-once` delivery) preserves exact stock counts via `inventory-service`'s idempotent primary-key reservation logic.

---

## Performance Benchmarks (`scripts/load.mjs`)

> **Workload:** `200` orders, `concurrency = 10`, stock reset before every run (`50` hoodies in stock → expected `409 Conflict` once sold out in synchronous stages).

| Stage / Scenario                            | Status Codes          | FX Source Split (`api` / `cache` / `none`) |  Throughput   | p50 Latency | p95 Latency | p99 Latency |
| :------------------------------------------ | :-------------------- | :----------------------------------------- | :-----------: | :---------: | :---------: | :---------: |
| **Stage 1 — Sync Baseline**                 | `201`: 150, `409`: 50 | `150` / `0` / `50`                         | `29.9 req/s`  |  `343 ms`   |  `402 ms`   |  `508 ms`   |
| **Stage 1 — Break-It (800 ms Inventory)**   | `201`: 150, `409`: 50 | `150` / `0` / `50`                         | `10.7 req/s`  |  `949 ms`   |  `975 ms`   |  `1065 ms`  |
| **Stage 2 — Redis Cold Cache**              | `201`: 150, `409`: 50 | `7` / `143` / `50` _(stampede)_            | `42.2 req/s`  |  `220 ms`   |  `280 ms`   |  `462 ms`   |
| **Stage 2 — Redis Warm Cache**              | `201`: 150, `409`: 50 | `0` / `150` / `50`                         | `44.1 req/s`  |  `219 ms`   |  `282 ms`   |  `301 ms`   |
| **Stage 2 — Break-It (Redis Down, 50 req)** | `201`: 34, `409`: 16  | `37` / `0` / `13` _(fallback)_             | `27.0 req/s`  |  `344 ms`   |  `447 ms`   |  `449 ms`   |
| **Stage 3 — Kafka Event-Driven**            | `202`: 200            | `10` / `140` / `50`                        | `207.2 req/s` |   `26 ms`   |  `181 ms`   |  `267 ms`   |
| **Stage 4 — Transactional Outbox**          | `202`: 200            | `10` / `140` / `50`                        | `246.4 req/s` |   `23 ms`   |  `171 ms`   |  `289 ms`   |

---

## Fault-Injection ("Break-It") Verification Matrix

| Experiment                        | Injected Failure                   | Observed System Behavior                                                             | Architectural Takeaway                                      |
| :-------------------------------- | :--------------------------------- | :----------------------------------------------------------------------------------- | :---------------------------------------------------------- |
| **Inventory Outage (Stage 1)**    | Stop `inventory-service`           | Immediate `HTTP 503 Service Unavailable`; 100% order loss                            | Synchronous calls couple availability across services.      |
| **Downstream Slowdown (Stage 1)** | `INVENTORY_LATENCY_MS=800`         | p50 jumped `343 ms → 949 ms`; throughput dropped `64%`                               | Slow dependencies cascade latency to every caller.          |
| **Redis Outage (Stage 2)**        | `docker compose stop redis`        | 0 failed orders; automatic fallback to FX API (`api: 37`)                            | Treat caches as optimizations, not hard dependencies.       |
| **Inventory Outage (Stage 3)**    | Stop `inventory-service`           | Orders accepted (`202`), queued in Kafka, drained on restart                         | Messaging decouples temporal availability between services. |
| **Kafka Outage (Stage 3 vs 4)**   | `docker compose stop kafka`        | Stage 3: orphaned `PENDING` orders. Stage 4: buffered in `outbox`, recovered cleanly | Transactional Outbox eliminates dual-write inconsistency.   |
| **Duplicate Delivery (Stage 4)**  | Reset `outbox.published_at = NULL` | All events re-delivered (`(duplicate)` logged); stock unchanged                      | At-least-once delivery requires idempotent consumers.       |

---

## Repository Structure

```text
krish-enterprise-architecture-lab/
├── .github/
│   └── workflows/
│       └── deploy-fx-rate-service.yml   # Keyless OIDC build, deploy & smoke-test pipeline
├── infra/
│   └── github-oidc-deploy-role.yml      # CloudFormation IaC for GitHub OIDC IAM Deploy Role
├── fx-rate-service/                     # Part 1: Serverless AWS Lambda FX Rate API
│   ├── serverless.ts                    # Serverless Framework config (Graviton arm64, HTTP API)
│   └── src/
│       ├── handlers/                    # health, get-rate, list-rates Lambda handlers
│       ├── lib/                         # rate-engine, HTTP helpers
│       └── local/dev-server.ts          # Local dev server (port 4000) for zero-cost testing
└── order-lab/                           # Part 2: Evolutionary Microservices Lab
    ├── docker-compose.yml               # PostgreSQL 16, Redis 7, Apache Kafka 3.9 (KRaft), Kafka UI
    ├── postgres/init.sql                # Database-per-service initialization (orders + inventory)
    ├── scripts/load.mjs                 # Concurrent load generator & percentile reporter
    ├── order-service/                   # NestJS Order Service (port 3000)
    └── inventory-service/               # NestJS Inventory Service (port 3001)
```

---

## Local Setup & Running the System

### Prerequisites

- **Node.js** 22.13+ (24 LTS recommended)
- **Docker Desktop** with Docker Compose

### 1. Start Local Infrastructure (PostgreSQL, Redis, Kafka)

```bash
cd order-lab
docker compose up -d
docker compose ps   # Wait until postgres, redis, and kafka report "healthy"
```

### 2. Start the FX Rate Service Locally (Zero AWS Cost)

```bash
cd fx-rate-service
npm ci
npm run dev         # Runs on http://localhost:4000
```

### 3. Configure & Start Microservices

```bash
# Terminal A — Inventory Service (port 3001)
cd order-lab/inventory-service
npm ci
npm run start:dev

# Terminal B — Order Service (port 3000)
cd order-lab/order-service
cp .env.example .env   # Set FX_API_URL=http://localhost:4000 (or your AWS API Gateway URL)
npm ci
npm run start:dev
```

### 4. Run Load Tests

```bash
# Terminal C — Reset stock and benchmark 200 orders (concurrency=10)
cd order-lab
curl -s -X POST http://localhost:3001/stock/reset > /dev/null
node scripts/load.mjs
```

---

## Architecture Decision Summary (ADR Highlight)

- **Decision:** Evolve `order-service → inventory-service` communication from synchronous HTTP to **Kafka events backed by the Transactional Outbox pattern**.
- **Why:** Eliminates synchronous availability coupling and isolates checkout latency from warehouse reservation latency, while guaranteeing zero lost events during broker outages.
- **Accepted Trade-offs:** Introduces **eventual consistency** (clients receive `202 Accepted` and poll/subscribe for `CONFIRMED` vs `REJECTED`), up to `500 ms` outbox polling delay, and the operational requirement for **idempotent consumers**.

---

## Author & Acknowledgements

- **Author:** K.K.D. Silva ([@dev-kithsara](https://github.com/dev-kithsara)) — Undergraduate, University of Colombo School of Computing (UCSC)
- **Module:** IS3221 — Contemporary Topics in Software Development
- **Industry Mentor / Guest Lecturer:** **Krishantha Dinesh** (Chief Architect, Brandix Digital) — _Deep Root Series Cloud Architecture Lab_
