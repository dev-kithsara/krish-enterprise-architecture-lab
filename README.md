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
> Built for **IS3221: Contemporary Topics in Software Development** at the **University of Colombo School of Computing (UCSC)**, under the industry supervision and guest mentorship of **Krishantha Dinesh** _(Chief Architect, Brandix Digital)_.
> **Author:** K.K.D. Silva ([@dev-kithsara](https://github.com/dev-kithsara)) — Computer Science / Software Engineering Undergraduate, UCSC.

> 📄 **Full lab report (PDF):** [23020997_krish-enterprise-architecture-lab_Report.pdf](./23020997_krish-enterprise-architecture-lab_Report.pdf)

**This is not a CRUD app.** It is a distributed-systems architecture that is *measured, broken on purpose, and re-engineered* across four stages. Each design change is justified by a benchmark, and each failure mode is reproduced with a screenshot.

## Key Engineering Impact

| Metric | Result | Evidence |
| :-- | :-- | :-- |
| **Median latency** | **93% p50 reduction: 343 ms → 23 ms** | Stage 1 → Stage 4 |
| **Throughput** | **8.2× gain: 29.9 → 246.4 req/s** | Stage 1 → Stage 4 |
| **FX API calls on warm cache** | **100% eliminated (150 → 0)** | Stage 2 Redis Cache-Aside |
| **Reliability under outages** | **Zero lost orders** during inventory and Kafka outages | Stages 3–4 fault injection |
| **Security / GitOps** | **Keyless AWS OIDC** deploys, no stored credentials | Part 1 pipeline |

---

## Table of Contents

1. [Executive Summary](#executive-summary)
2. [Core System Design & Architecture Competencies](#core-system-design--architecture-competencies-demonstrated)
3. [System Architecture](#system-architecture)
4. [Architectural Evolution (Stages 1–4)](#architectural-evolution-stages-1-to-4)
5. [Performance Benchmarks](#performance-benchmarks-scriptsloadmjs)
6. [Verified Execution Evidence & Fault-Injection Gallery](#verified-execution-evidence--fault-injection-gallery)
7. [Fault-Injection Verification Matrix](#fault-injection-break-it-verification-matrix)
8. [Architecture Decision Record (Summary)](#architecture-decision-record-adr-summary)
9. [Repository Structure](#repository-structure)
10. [Local Setup & Quick Start](#local-setup--quick-start)
11. [Author & Acknowledgements](#author--acknowledgements)

---

## Executive Summary

Production architectures **evolve in response to measurable bottlenecks and failure modes**. This repository covers two integrated parts:

1. **Part 1 — Serverless Cloud & Keyless GitOps (AWS):** A Foreign Exchange (FX) Rate API on AWS Lambda (`arm64` Graviton) and API Gateway. It is deployed by a **zero-secret GitHub Actions OIDC pipeline** with CloudFormation IaC.
2. **Part 2 — Evolutionary Microservices (Stages 1 → 4):** A multi-currency order system (`order-service` + `inventory-service`, NestJS). It is refactored through **Synchronous HTTP → Redis Cache-Aside → Event-Driven Kafka → Transactional Outbox**. Every stage has load benchmarks (`p50`/`p95`/`p99`, throughput) and "break-it" fault-injection tests.

---

## Core System Design & Architecture Competencies Demonstrated

| Architectural Pillar | Production Patterns & Concepts Implemented |
| :-- | :-- |
| **Cloud & DevOps / GitOps** | AWS Lambda (`nodejs24.x`, `arm64`), HTTP API Gateway, CloudFormation IaC, keyless GitHub Actions CI/CD via **AWS IAM OIDC** (`sub`-scoped trust policy), no long-lived access keys, automated smoke tests, teardown hygiene. |
| **Microservices & Resilience** | Independent NestJS services (`order-service`, `inventory-service`, `fx-rate-service`), **Database-per-Service** (`orders` and `inventory` DBs), explicit HTTP timeouts (`AbortSignal.timeout`), graceful shutdown hooks, fault isolation. |
| **Caching Engineering** | **Redis Cache-Aside** with TTL, cold vs. warm benchmarking, observed **Cache Stampede**, and **Graceful Degradation** (fail-fast `enableOfflineQueue: false` with automatic API fallback on Redis outage). |
| **Event-Driven Architecture** | **Apache Kafka (KRaft)** without ZooKeeper, 3-partition topics, **order-preserving partitioning** (`key = orderId`), consumer groups, and asynchronous `202 Accepted` workflows. |
| **Data Consistency & Reliability** | Reproduced the **Dual-Write Problem** and fixed it with the **Transactional Outbox**. Atomic SQL stock reservation (`UPDATE ... WHERE available >= $2`), relay using **`FOR UPDATE SKIP LOCKED`**, **at-least-once delivery**, **idempotent consumers** (`ON CONFLICT DO NOTHING` on `order_id` PK). |
| **Performance & Engineering Judgment** | Load tests (200 requests, concurrency 10), percentile analysis (`p50`/`p95`/`p99`), bottleneck identification, chaos drills, and trade-offs recorded in an **ADR**. |

---

## System Architecture

### End-to-End View

```mermaid
flowchart LR
    subgraph CICD["GitOps (push to main)"]
        GH["GitHub Actions"]
    end

    subgraph AWS["AWS us-west-1"]
        OIDC["IAM OIDC Role<br/>(short-lived STS, no stored keys)"]
        CFN["CloudFormation"]
        APIGW["API Gateway<br/>(HTTP API)"]
        LAMBDA["Lambda arm64<br/>fx-rate-service"]
        APIGW --> LAMBDA
    end

    GH -- "OIDC JWT" --> OIDC
    OIDC --> CFN
    CFN -. "provisions" .-> APIGW

    subgraph LAB["order-lab (Docker Compose)"]
        CLIENT["Client"]
        ORDER["order-service :3000<br/>NestJS"]
        INV["inventory-service :3001<br/>NestJS"]
        REDIS[("Redis :6379<br/>FX cache-aside")]
        PGO[("Postgres: orders DB<br/>orders + outbox")]
        PGI[("Postgres: inventory DB<br/>stock + reservations")]
        KAFKA{{"Kafka :9092<br/>orders.placed / inventory.results"}}
    end

    CLIENT -- "POST /orders" --> ORDER
    ORDER -- "FX rates (cache miss)" --> APIGW
    ORDER <--> REDIS
    ORDER --> PGO
    ORDER -- "Stage 1-2: sync HTTP" --> INV
    ORDER -- "Stage 3-4: OrderPlaced (via outbox relay)" --> KAFKA
    KAFKA --> INV
    INV --> PGI
    INV -- "InventoryResult" --> KAFKA
    KAFKA --> ORDER
```

### Stage 4 — Transactional Outbox & Idempotent Consumer

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant O as order-service
    participant DB as Postgres (orders DB)
    participant R as OutboxRelay (500 ms poll)
    participant K as Kafka (orders.placed)
    participant I as inventory-service
    participant IDB as Postgres (inventory DB)

    C->>O: POST /orders
    O->>DB: BEGIN
    O->>DB: INSERT orders (status = PENDING)
    O->>DB: INSERT outbox (OrderPlaced)
    O->>DB: COMMIT (single ACID transaction)
    O-->>C: 202 Accepted

    loop every 500 ms
        R->>DB: SELECT ... WHERE published_at IS NULL FOR UPDATE SKIP LOCKED
        DB-->>R: unpublished events
        R->>K: publish (key = orderId)
        K-->>R: ack
        R->>DB: UPDATE outbox SET published_at = now()
    end

    K->>I: OrderPlaced (at-least-once)
    I->>IDB: INSERT reservation ... ON CONFLICT (order_id) DO NOTHING
    alt first delivery
        I->>IDB: UPDATE stock SET available = available - qty WHERE available >= qty
        I->>K: InventoryResult (CONFIRMED or REJECTED)
    else duplicate delivery
        I-->>K: no-op, stock unchanged (logged as duplicate)
    end
    K->>O: InventoryResult
    O->>DB: UPDATE orders SET status = CONFIRMED or REJECTED
```

> If Kafka is down, the commit in steps 2–5 still succeeds. The event waits in `outbox` and the relay publishes it once the broker recovers.

---

## Architectural Evolution (Stages 1 to 4)

### Part 1: Serverless FX Rate Service & Keyless GitOps (`fx-rate-service/`, `infra/`, `.github/workflows/`)

- **Serverless API:** `/health`, `/rates`, and `/rates/{pair}` in TypeScript, bundled with `serverless-esbuild` for AWS Lambda (`arm64`).
- **Zero-secret CI/CD:** GitHub Actions swaps a short-lived OIDC JWT for temporary STS credentials. The CloudFormation-provisioned IAM role is limited to `repo:dev-kithsara/krish-enterprise-architecture-lab:ref:refs/heads/main`.
- **Verified GitOps loop:** Bumping `SERVICE_VERSION` from `1.0.0` to `1.1.0` and pushing to `main` built, deployed and smoke-tested the live endpoint with no console intervention.

### Part 2: Order & Inventory System (`order-lab/`)

| Stage | Design | Measured finding |
| :-- | :-- | :-- |
| **1 — Sync HTTP** | `order-service` → FX API → `inventory-service` (HTTP) → Postgres → `201 Created` | Latency is the sum of every downstream call. An inventory outage gives `503`, and a slow inventory (800 ms) gives p50 `949 ms`. |
| **2 — Redis Cache-Aside** | `ioredis` in front of the FX API, 30 s TTL, fail-fast client | Warm cache removes **100%** of FX calls and p50 drops `343 → 219 ms`. Cold start showed a **cache stampede** (`7` concurrent API calls for `3` non-USD currencies). A Redis outage falls back to the API with no failed orders. |
| **3 — Kafka (EDA)** | `orders.placed` / `inventory.results` topics (3 partitions each). Order saved as `PENDING`, responds `202 Accepted`. | Checkout is decoupled from inventory (p50 `26 ms`). Stopping Kafka exposed the **Dual-Write Problem**: orders committed in Postgres but never published, stuck in `PENDING`. |
| **4 — Transactional Outbox** | `orders` + `outbox` rows in one ACID transaction. `OutboxRelay` polls every 500 ms with `FOR UPDATE SKIP LOCKED`. | Orders survive a full Kafka outage. Replaying all events leaves stock unchanged because of PK-based idempotency. |

---

## Performance Benchmarks (`scripts/load.mjs`)

> **Workload:** `200` orders, `concurrency = 10`, stock reset before every run (`50` hoodies in stock, so `409 Conflict` appears once sold out in the synchronous stages).

| Stage / Scenario | Status Codes | FX Source Split (`api` / `cache` / `none`) | Throughput | p50 | p95 | p99 |
| :-- | :-- | :-- | :-: | :-: | :-: | :-: |
| **Stage 1 — Sync Baseline** | `201`: 150, `409`: 50 | `150` / `0` / `50` | `29.9 req/s` | `343 ms` | `402 ms` | `508 ms` |
| **Stage 1 — Break-It (800 ms Inventory)** | `201`: 150, `409`: 50 | `150` / `0` / `50` | `10.7 req/s` | `949 ms` | `975 ms` | `1065 ms` |
| **Stage 2 — Redis Cold Cache** | `201`: 150, `409`: 50 | `7` / `143` / `50` _(stampede)_ | `42.2 req/s` | `220 ms` | `280 ms` | `462 ms` |
| **Stage 2 — Redis Warm Cache** | `201`: 150, `409`: 50 | `0` / `150` / `50` | `44.1 req/s` | `219 ms` | `282 ms` | `301 ms` |
| **Stage 2 — Break-It (Redis Down, 50 req)** | `201`: 34, `409`: 16 | `37` / `0` / `13` _(fallback)_ | `27.0 req/s` | `344 ms` | `447 ms` | `449 ms` |
| **Stage 3 — Kafka Event-Driven** | `202`: 200 | `10` / `140` / `50` | `207.2 req/s` | `26 ms` | `181 ms` | `267 ms` |
| **Stage 4 — Transactional Outbox** | `202`: 200 | `10` / `140` / `50` | `246.4 req/s` | `23 ms` | `171 ms` | `289 ms` |

---

## Verified Execution Evidence & Fault-Injection Gallery

Every image below is a real terminal or console capture from the lab. Expand a section to inspect it.

### Part 1 — Keyless GitOps on AWS

<details open>
<summary><b>Highlight: live deployment through GitHub Actions OIDC</b></summary>

<p align="center"><img src="./order-lab-screenshots/p1-01-actions-run1-deploy.png" alt="GitHub Actions run 1: keyless deploy to AWS" width="85%"></p>

**Takeaway:** The first pipeline run assumed an AWS role through OIDC and deployed the Lambda with no stored secrets.

</details>

<details>
<summary><b>More Part 1 evidence (GitOps loop, trust policy, live endpoint)</b></summary>

<p align="center"><img src="./order-lab-screenshots/p1-02-actions-run2-gitops.png" alt="GitHub Actions run 2: GitOps version bump" width="85%"></p>

**Takeaway:** Pushing a version bump to `main` redeployed and smoke-tested automatically (the GitOps loop).

<p align="center"><img src="./order-lab-screenshots/p1-03-oidc-trust-sub.png" alt="IAM trust policy scoped by OIDC sub claim" width="85%"></p>

**Takeaway:** The trust policy is scoped by the `sub` claim to this repo's `main` branch only (least privilege).

<p align="center"><img src="./order-lab-screenshots/p1-04-live-health-check.png" alt="Live health check on AWS API Gateway" width="85%"></p>

**Takeaway:** The live API Gateway `/health` endpoint reports the deployed service version.

</details>

### Stage 1 — Synchronous HTTP Baseline

<details open>
<summary><b>Highlight: baseline vs. 800 ms slow inventory (p50 343 ms → 949 ms)</b></summary>

<p align="center"><img src="./order-lab-screenshots/s1-03-loadtest-normal.png" alt="Stage 1 baseline load test" width="85%"></p>

**Takeaway:** The baseline gives `29.9 req/s` with p50 `343 ms` for 150 × `201` and 50 × `409`.

<p align="center"><img src="./order-lab-screenshots/s1-04-break-slow-inventory-loadtest.png" alt="Stage 1 load test with 800 ms inventory latency" width="85%"></p>

**Takeaway:** With inventory at 800 ms, throughput falls to `10.7 req/s` (−64%) and p50 rises to `949 ms`, so slow dependencies cascade to every caller.

</details>

<details>
<summary><b>More Stage 1 evidence (per-call timings, inventory outage)</b></summary>

<p align="center"><img src="./order-lab-screenshots/s1-02-sample-order-timings.png" alt="Sample order timing breakdown" width="85%"></p>

**Takeaway:** End-to-end latency is the sum of `fxMs + inventoryMs + dbMs`.

<p align="center"><img src="./order-lab-screenshots/s1-01-inventory-down-error.png" alt="Order request failing when inventory is down" width="85%"></p>

**Takeaway:** With inventory stopped, order intake fails immediately with `503`, because synchronous calls couple availability.

</details>

### Stage 2 — Redis Cache-Aside

<details open>
<summary><b>Highlight: warm cache removes 100% of FX calls (150 → 0)</b></summary>

<p align="center"><img src="./order-lab-screenshots/s2-02-loadtest-warm-cache.png" alt="Stage 2 warm cache load test" width="85%"></p>

**Takeaway:** On a warm cache the FX split is `0 / 150 / 50`, with p50 `219 ms` and p99 `301 ms`.

</details>

<details>
<summary><b>More Stage 2 evidence (cold-cache stampede, Redis inspection, Redis outage)</b></summary>

<p align="center"><img src="./order-lab-screenshots/s2-01-loadtest-cold-cache.png" alt="Stage 2 cold cache load test" width="85%"></p>

**Takeaway:** The cold start made `7` API calls for `3` non-USD currencies: a real **cache stampede** under concurrency.

<p align="center"><img src="./order-lab-screenshots/s2-03-redis-inspect.png" alt="Inspecting cached FX keys and TTL in Redis" width="85%"></p>

**Takeaway:** The cached FX keys and their TTLs can be checked directly in Redis.

<p align="center"><img src="./order-lab-screenshots/s2-04-break-redis-down.png" alt="Load test with Redis stopped" width="85%"></p>

**Takeaway:** With Redis stopped, orders still succeeded by falling back to the FX API (`api: 37`). The cache is an optimization, not a hard dependency.

</details>

### Stage 3 — Event-Driven Architecture (Kafka)

<details open>
<summary><b>Highlight: 202 Accepted at 207 req/s, p50 26 ms</b></summary>

<p align="center"><img src="./order-lab-screenshots/s3-03-loadtest.png" alt="Stage 3 Kafka load test" width="85%"></p>

**Takeaway:** Decoupling inventory behind Kafka took p50 from `343 ms` to `26 ms` and throughput to `207.2 req/s`.

</details>

<details>
<summary><b>More Stage 3 evidence (startup, async flow, outage resilience, dual-write bug)</b></summary>

<p align="center"><img src="./order-lab-screenshots/s3-01-kafka-startup-logs.png" alt="Kafka and consumer startup logs" width="85%"></p>

**Takeaway:** Kafka (KRaft) started and the consumer group joined with partitions assigned.

<p align="center"><img src="./order-lab-screenshots/s3-02-order-202-and-poll.png" alt="Order returns 202 then is polled to CONFIRMED" width="85%"></p>

**Takeaway:** The client gets `202 Accepted` and the order moves from `PENDING` to its final state asynchronously.

<p align="center"><img src="./order-lab-screenshots/s3-04-break-inventory-down.png" alt="Orders accepted while inventory is down" width="85%"></p>

**Takeaway:** With inventory down, orders were still accepted and queued in Kafka, then drained after restart.

<p align="center"><img src="./order-lab-screenshots/s3-05-dual-write-bug.png" alt="Dual-write bug: orders stuck in PENDING after Kafka outage" width="85%"></p>

**Takeaway:** With Kafka down, Postgres committed the order but the event was lost. Orders stayed `PENDING` forever (the **Dual-Write Problem**), which motivated Stage 4.

</details>

### Stage 4 — Transactional Outbox

<details open>
<summary><b>Highlight: 246.4 req/s, p50 23 ms, plus outbox statistics</b></summary>

<p align="center"><img src="./order-lab-screenshots/s4-01-loadtest-and-outbox-stats.png" alt="Stage 4 load test and outbox stats" width="85%"></p>

**Takeaway:** The outbox kept the best latency and throughput (`23 ms`, `246.4 req/s`) and gave durable event publishing.

</details>

<details>
<summary><b>More Stage 4 evidence (Kafka outage, recovery, duplicate delivery)</b></summary>

<p align="center"><img src="./order-lab-screenshots/s4-02-break-kafka-down-waiting.png" alt="Kafka stopped: events waiting in outbox" width="85%"></p>

**Takeaway:** With Kafka down, orders are still accepted and their events wait safely in the `outbox` table.

<p align="center"><img src="./order-lab-screenshots/s4-03-kafka-recovered-confirmed.png" alt="Kafka recovered: orders confirmed" width="85%"></p>

**Takeaway:** When Kafka returned, the relay published the backlog and orders reached `CONFIRMED`. No order was lost.

<p align="center"><img src="./order-lab-screenshots/s4-04-at-least-once-duplicate.png" alt="Duplicate delivery handled idempotently" width="85%"></p>

**Takeaway:** Re-delivering every event left stock unchanged, because the idempotent consumer logged `(duplicate)` and did nothing.

</details>

---

## Fault-Injection ("Break-It") Verification Matrix

| Experiment | Injected Failure | Observed System Behavior | Architectural Takeaway |
| :-- | :-- | :-- | :-- |
| **Inventory Outage (Stage 1)** | Stop `inventory-service` | Immediate `HTTP 503`; orders lost | Synchronous calls couple availability across services. |
| **Downstream Slowdown (Stage 1)** | `INVENTORY_LATENCY_MS=800` | p50 `343 → 949 ms`; throughput down `64%` | Slow dependencies cascade latency to every caller. |
| **Redis Outage (Stage 2)** | `docker compose stop redis` | 0 failed orders; fallback to FX API (`api: 37`) | Treat caches as optimizations, not hard dependencies. |
| **Inventory Outage (Stage 3)** | Stop `inventory-service` | Orders accepted (`202`), queued in Kafka, drained on restart | Messaging decouples availability between services. |
| **Kafka Outage (Stage 3 vs 4)** | `docker compose stop kafka` | Stage 3: orphaned `PENDING` orders. Stage 4: buffered in `outbox`, recovered cleanly | The Transactional Outbox removes dual-write inconsistency. |
| **Duplicate Delivery (Stage 4)** | Reset `outbox.published_at = NULL` | All events re-delivered (`(duplicate)` logged); stock unchanged | At-least-once delivery requires idempotent consumers. |

---

## Architecture Decision Record (ADR) Summary

- **Decision:** Move `order-service → inventory-service` communication from synchronous HTTP to **Kafka events backed by the Transactional Outbox pattern**.
- **Why:** It removes synchronous availability coupling, isolates checkout latency from warehouse reservation latency, and prevents event loss during broker outages.
- **Accepted trade-offs:**
  - **Eventual consistency:** clients get `202 Accepted` and poll for `CONFIRMED` or `REJECTED`.
  - Up to `500 ms` of outbox polling delay.
  - Consumers **must be idempotent**, because delivery is at-least-once.
  - More operational components to run (Kafka, relay).

---

## Repository Structure

```text
krish-enterprise-architecture-lab/
├── 23020997_krish-enterprise-architecture-lab_Report.pdf   # Full lab report
├── .github/
│   └── workflows/
│       └── deploy-fx-rate-service.yml   # Keyless OIDC build, deploy & smoke-test pipeline
├── infra/
│   └── github-oidc-deploy-role.yml      # CloudFormation: GitHub OIDC IAM deploy role
├── fx-rate-service/                     # Part 1: Serverless AWS Lambda FX Rate API
│   ├── serverless.ts                    # Serverless Framework config (arm64, HTTP API)
│   ├── events/                          # Sample Lambda invoke events
│   └── src/
│       ├── handlers/                    # health, get-rate, list-rates
│       ├── lib/                         # rate-engine, HTTP helpers
│       └── local/dev-server.ts          # Local dev server (port 4000)
├── order-lab/                           # Part 2: Evolutionary microservices lab
│   ├── docker-compose.yml               # Postgres 16, Redis 7, Kafka 3.9 (KRaft), Kafka UI
│   ├── postgres/init.sql                # Database-per-service initialization
│   ├── scripts/load.mjs                 # Load generator & percentile reporter
│   ├── order-service/                   # NestJS Order Service (:3000): orders, fx, outbox, messaging
│   └── inventory-service/               # NestJS Inventory Service (:3001): stock, Kafka consumer
└── order-lab-screenshots/               # 19 verified evidence screenshots (p1-*, s1-* … s4-*)
```

---

## Local Setup & Quick Start

**Prerequisites:** Node.js 22.13+ (24 LTS recommended) and Docker Desktop with Compose.

```bash
# 1. Infrastructure (Postgres, Redis, Kafka)
cd order-lab
docker compose up -d
docker compose ps        # wait until postgres, redis and kafka are healthy
```

```bash
# 2. FX Rate Service locally (zero AWS cost)
cd fx-rate-service
npm ci
npm run dev              # http://localhost:4000
```

```bash
# 3. Microservices
# Terminal A: Inventory Service (:3001)
cd order-lab/inventory-service
npm ci
npm run start:dev

# Terminal B: Order Service (:3000)
cd order-lab/order-service
cp .env.example .env     # set FX_API_URL=http://localhost:4000 (or your API Gateway URL)
npm ci
npm run start:dev
```

```bash
# 4. Benchmark: reset stock, then run 200 orders at concurrency 10
cd order-lab
curl -s -X POST http://localhost:3001/stock/reset > /dev/null
node scripts/load.mjs
```

---

## Author & Acknowledgements

- **Author:** K.K.D. Silva ([@dev-kithsara](https://github.com/dev-kithsara)) — Computer Science / Software Engineering Undergraduate, University of Colombo School of Computing (UCSC)
- **Module:** IS3221 — Contemporary Topics in Software Development (Deep Root Series)
- **Industry Mentor / Guest Lecturer:** **Krishantha Dinesh** (Chief Architect, Brandix Digital)
