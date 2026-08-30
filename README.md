# Real-Time Paper Trading & Portfolio Valuation

## Contents

- [1. Overview](#1-overview)
- [2. Core Features](#2-core-features)
- [3. Architecture & Tech Stack](#3-architecture--tech-stack)
- [4. System Architecture Flow](#4-system-architecture-flow)
- [5. Data Models (JSON Contracts)](#5-data-models-json-contracts)
- [6. Implementation Phases (Roadmap)](#6-implementation-phases-roadmap)
- [7. Deploying to AWS](#7-deploying-to-aws)
  - [Stage 1: SQS + Lambda (proof of concept)](#stage-1-sqs--lambda-proof-of-concept)
  - [Stage 2: Real Kafka on one EC2 instance](#stage-2-real-kafka-on-one-ec2-instance)
  - [Stage 3: Managed Kafka with Amazon MSK](#stage-3-managed-kafka-with-amazon-msk)
  - [Stage 4, Alternative A: Kubernetes with EKS](#stage-4-alternative-a-kubernetes-with-eks)
  - [Stage 4, Alternative B: Managed Flink (no Kubernetes)](#stage-4-alternative-b-managed-flink-no-kubernetes)
  - [Choosing between Alternative A and Alternative B](#choosing-between-alternative-a-and-alternative-b)
  - [Shared: GitHub Actions to AWS via OIDC](#shared-github-actions-to-aws-via-oidc)
  - [Shared: Infrastructure as Code with OpenTofu](#shared-infrastructure-as-code-with-opentofu)
- [8. Design Questions](#8-design-questions)
- [9. Scope Guardrails](#9-scope-guardrails)
- [10. Possible Depth Extensions](#10-possible-depth-extensions)
- [11. Team Structure & Working Agreement (Suggestion)](#11-team-structure--working-agreement-suggestion)
- [Appendix](#appendix)
  - [A. Is this the safest, highest-value learning path?](#a-is-this-the-safest-highest-value-learning-path)
  - [B. Further Reading](#b-further-reading)

---

> ### Recommended development path
>
> **Adopt these three from Day 1 and keep them unchanged through every stage.**
>
> Kafka, EKS and Flink deliberately change shape at every rung of the [four-stage ladder in Section 7](#7-deploying-to-aws) — that is what the ladder is *for*. These three never change. They are process and tooling decisions rather than infrastructure decisions, so there is no cheap starter version to outgrow and nothing to gain by deferring them. It is the same argument Section 7 makes about DynamoDB being identical in all four stages: not everything needs a ladder.
>
> 1. **[Testcontainers](#cross-cutting-testing--local-and-ci-github-actions)** for local dev and CI — real Kafka, Redis and DynamoDB in your tests from the first line of code, not mocks. One container definition serves both the IDE and GitHub Actions, and it outlives every stage because the wire protocols never change.
> 2. **[OpenTofu](#shared-infrastructure-as-code-with-opentofu)** for infrastructure as code — every AWS resource in every stage, provisioned the same way. Clicking through the console works right up until Stage 3 costs ~$550/month and the only affordable habit is `destroy` at the end of a session and `apply` at the start of the next.
> 3. **[GitHub Actions → AWS via OIDC](#shared-github-actions-to-aws-via-oidc)** for keyless deploys — no long-lived AWS credentials in GitHub Secrets, ever. A stored access key is a liability from the moment it exists, and retrofitting OIDC later doesn't undo the fact that it existed.

---

## 1. Overview

A paper-trading app that streams live prices, lets users simulate trades, and updates portfolio value in real time.

**The technical challenge is maintaining state across two independent event streams that arrive continuously and out of order.** Specifically:

- Joining a **market-tick stream** and a **user-order stream** on shared keyed state.
- Deciding **event-time vs. processing-time** semantics and handling late or out-of-order ticks with watermarks — a watermark is the cutoff that says "everything up to time T has been seen; anything older that shows up now is late."
- Guaranteeing **exactly-once** processing so a replayed order doesn't double-spend a user's cash.
- **Checkpointing and recovering** engine state so a crash doesn't lose or corrupt portfolios.
- Handling **backpressure** when ticks arrive faster than we can process them.
- Locating the **authoritative "can this user afford this?" check** correctly in a distributed system, where the truth lives in the stream processor instead of the web backend.

The goal is to learn distributed stream processing and build a correct, fault-tolerant, stateful stream join with real consistency guarantees.

---

## 2. Core Features

1. **Live Market Ingestion** — Stream real-time ticker data from a free provider into Kafka.
2. **Interactive Charting UI** — Render live price movement in the browser with a professional charting library.
3. **Simulated Order Execution** — Provision each user with virtual cash (e.g., $100,000) and process market Buy/Sell orders.
4. **Real-Time Portfolio Valuation** — Continuously join the live tick stream against each user's position state and recompute total portfolio value on every relevant price change.

The engineering difficulty is in [Section 8 (Design Questions)](#8-design-questions) and [Section 10 (Possible Depth Extensions)](#10-possible-depth-extensions).

---

## 3. Architecture & Tech Stack

| Layer | Choice | Notes |
|---|---|---|
| Message Broker | **Apache Kafka** | KRaft mode — Kafka's own built-in consensus, so there's no separate ZooKeeper cluster to run. Runs locally in a container for dev. |
| Stream Processing | **Kafka Streams** | Stateful keyed joins, watermarking, checkpointing. |
| State / Fast Reads | **Redis** | Holds latest computed portfolio values for fast frontend reads. |
| Durable Storage | **DynamoDB** | `Users` and `Orders` tables — account provisioning and a permanent order history. |
| Ingestion (Producer) | **Python** | Connects to a free websocket feed, publishes JSON to Kafka. |
| Backend / Fan-out | **WebSocket server** (language TBD) | Subscribes to Redis, pushes updates to the browser; accepts order submissions. |
| Frontend | TypeScript(?) + **TradingView Lightweight Charts** | Free, open-source, canvas-based charts. |

### Durable storage: where a user's $100,000 comes from

Kafka is a log and Redis is a cache — neither is a home for an account. Nothing in a topic or a Redis hash explains where a brand-new user's starting $100,000 came from, and Redis losing a key would quietly lose someone's portfolio. **DynamoDB is the durable answer**, and it fills two gaps the rest of the stack leaves open.

The **`Users`** table is how a user gets provisioned. When the engine sees its first order for a `user_id` with no keyed state yet, it reads that user's row once, seeds cash and holdings into its state store, and never reads it again — after that the in-memory keyed state is authoritative for the affordability check ([Section 8.1](#81-where-does-the-affordability-check-happen)). That single bootstrap read is what turns a row in a table into live state in the engine.

The **`Orders`** table is the audit trail: every fill and every rejection, written once and kept. It is deliberately distinct from Redis, which only ever holds the *latest* value, and from the `user-orders` topic, which is a stream of *requests* rather than a record of outcomes. "What did this user actually trade last Tuesday?" is a question only DynamoDB can answer.

**Future upgrade path: DynamoDB → PostgreSQL.** DynamoDB is the right call while every access is a key lookup — one user, one order, by ID. It stops being the right call when the questions change shape: joining `Users` against `Orders` for reporting, letting an analyst run an ad-hoc query nobody designed a table for, or wrapping the cash debit and the order write in one ACID transaction across both tables. NoSQL wants a table shaped per access pattern; none of those needs knows its access pattern in advance. **Amazon RDS for PostgreSQL** is the migration when that day arrives, and it touches the storage layer only — nothing upstream of it changes.

### Data source: crypto vs. equities

- **Real-time equity data** is paywalled, limited, and heavily rate-limited.
- **Equity markets close**, making development and testing awkward during evenings and weekends.
- **Crypto** websockets from major exchanges (Coinbase [public feed](https://docs.cdp.coinbase.com/exchange/websocket-feed/overview)) are free and run 24/7.

**Decision:** crypto, for 24/7 availability.

### Engine: Kafka Streams first, Flink later

Apache Flink is the more famous tool for this kind of problem, and learning it is a legitimate goal — but it isn't a Day 1 requirement here. This workload is one keyed join, one valuation calculation, and one Redis sink, and every event originates from a Kafka topic. Kafka Streams handles all of that natively: keyed state stores backed by RocksDB (an embedded key-value store the app keeps on local disk) for the per-user cash/holdings check, `processing.guarantee=EXACTLY_ONCE_V2` for exactly-once, changelog topics (a Kafka topic that mirrors every write to a state store, so a crashed instance rebuilds its state by replaying it) and windowed joins with an event-time grace period for late ticks. That covers most of [Section 8](#8-design-questions) without a second cluster to operate.

Flink earns its keep when you hit a real wall: joins across streams with different time semantics at scale, non-Kafka sources, a partition-count/throughput ceiling, or a need for Flink-specific tooling (SQL API, savepoints, web UI). Kafka Streams' known gaps — coarse error handling via `StreamsUncaughtExceptionHandler`, no built-in SQL layer or operational web UI — are real but not blockers at this scale. ([Confluent's own comparison](https://www.confluent.io/blog/apache-flink-apache-kafka-streams-comparison-guideline-users/) reaches the same conclusion, which is notable given they sell managed Flink.) Swapping engines later is a change to one component, not a redesign — see [Stage 4, Alternative B](#stage-4-alternative-b-managed-flink-no-kubernetes).

---

## 4. System Architecture Flow

**This is the *logical* design, and it is the only diagram in this document that isn't about infrastructure.** It shows the components and the data flow between them — what produces ticks, what holds state, what decides a fill — and all of that stays true no matter where the code actually runs. [Section 7](#7-deploying-to-aws) has five more diagrams, one per deployment rung, and each of them is this same picture instantiated on progressively more real infrastructure: Lambdas and queues at Stage 1, processes on a box at Stage 2, a managed broker at Stage 3, containers or a managed engine at Stage 4. If a box below changes shape in Section 7, that's a hosting decision; if the arrows changed, that would be a redesign.

```mermaid
%%{init: {"theme": "dark"}}%%
graph TD
    subgraph INGEST["📡 Market Data Ingestion"]
        Market[/"🌐 Live Market Feed<br>Coinbase WS, 24-7 crypto"/]
        Ingest["🐍 Python Producer<br>normalize + reconnect"]
    end

    subgraph BROKER["📨 Apache Kafka (KRaft)"]
        KTicks(["📈 market-ticks<br>keyed by ticker"])
        KOrders(["🧾 user-orders<br>keyed by user"])
    end

    subgraph CORE["🧠 Stream Processing Core"]
        Engine{{"⚙️ Kafka Streams App<br>keyed state, event time<br>exactly-once PnL join"}}
        State[("💾 Redis<br>latest valuations")]
        DDB[("📒 DynamoDB<br>Users + Orders tables")]
    end

    subgraph CLIENT["💻 Client Layer"]
        Backend["🔌 WebSocket Server<br>+ order intake"]
        UI["🖥️ TypeScript Frontend<br>TradingView charts"]
    end

    Market -->|"live ticks"| Ingest
    Ingest -->|"publish JSON"| KTicks
    KTicks -->|"tick stream"| Engine
    UI -->|"submit order, HTTP POST"| Backend
    Backend -->|"publish order"| KOrders
    KOrders -->|"order stream"| Engine
    Engine -->|"execution + PnL"| State
    State -->|"pub/sub"| Backend
    Engine -.->|"fill or reject"| Backend
    Backend -->|"live push"| UI
    DDB -->|"bootstrap user state"| Engine
    Engine -->|"durable order history"| DDB

    classDef feed fill:#0d47a1,stroke:#82b1ff,stroke-width:2px,color:#ffffff
    classDef producer fill:#1565c0,stroke:#82b1ff,stroke-width:2px,color:#ffffff
    classDef topic fill:#00897b,stroke:#80cbc4,stroke-width:2px,color:#ffffff
    classDef compute fill:#5e35b1,stroke:#b39ddb,stroke-width:3px,color:#ffffff
    classDef store fill:#2e7d32,stroke:#a5d6a7,stroke-width:2px,color:#ffffff
    classDef durable fill:#ad1457,stroke:#f48fb1,stroke-width:2px,color:#ffffff
    classDef client fill:#e65100,stroke:#ffcc80,stroke-width:2px,color:#ffffff

    class Market feed
    class Ingest producer
    class KTicks,KOrders topic
    class Engine compute
    class State store
    class DDB durable
    class Backend,UI client

    linkStyle 0,1,2 stroke:#42a5f5,stroke-width:2px
    linkStyle 3,4,5 stroke:#ff7043,stroke-width:2px
    linkStyle 6,7,9,10,11 stroke:#66bb6a,stroke-width:2px
    linkStyle 8 stroke:#ffd54f,stroke-width:2px
```

> **Note:** the Kafka Streams app is the single source of truth for cash, holdings, and whether a trade can execute — DynamoDB seeds that state when a user is first seen and records what the engine decided, but it never adjudicates a trade. This is also exactly what runs on your laptop during development — real Kafka, real Kafka Streams, Testcontainers-backed — which is why the logical design and the local stack are the same drawing.

---

## 5. Data Models (JSON Contracts)

> **Money/Quantity is stored as integers (cents / satoshis) instead of floats** to avoid floating-point drift.

### A. Market Tick Event: `market-ticks`
```json
{
  "ticker": "BTC-USD",
  "price_cents": 7811315,
  "volume": 150,
  "event_time": 1718293049102
}
```
`event_time` is the source/exchange timestamp. Used for event-time processing and watermarks.

### B. User Order Event: `user-orders`
```json
{
  "order_id": "ord_8923a",
  "user_id": "usr_001",
  "ticker": "BTC-USD",
  "action": "BUY",
  "quantity": 100000000,
  "client_time": 1718293050000
}
```
- no `execution_price` because it is decided by the engine against current market state at the moment of execution ([Section 8.2](#82-what-is-the-execution-price)).
- `quantity` are in each asset's base units (e.g. satoshis for BTC, 100000000 = 1 BTC)

### C. Portfolio State Update: Engine → Redis
```json
{
  "user_id": "usr_001",
  "cash_cents": 2188685,
  "holdings": {
    "BTC-USD": 100000000
  },
  "live_equity_cents": 7811315,
  "total_portfolio_cents": 10000000,
  "last_updated": 1718293050150,
  "last_processed_order": "ord_8923a"
}
```
- `holdings` are in each asset's base units (e.g. satoshis for BTC, 100000000 = 1 BTC)

### D. Order Result: Engine → Backend
```json
{
  "order_id": "ord_8923a",
  "user_id": "usr_001",
  "status": "FILLED",
  "reason": null,
  "fill_price_cents": 7811315,
  "processed_at": 1718293050140
}
```
- `status` can be `FILLED | REJECTED_INSUFFICIENT_FUNDS | REJECTED_INSUFFICIENT_HOLDINGS | REJECTED_DUPLICATE`.

### E. `Users` table (DynamoDB)
```json
{
  "user_id": "usr_001",
  "starting_cash_cents": 10000000,
  "cash_cents": 2188685,
  "holdings": {
    "BTC-USD": 100000000
  },
  "created_at": 1718200000000
}
```
- partition key is `user_id`. This row is how a user exists at all — writing it with `starting_cash_cents: 10000000` *is* the $100,000 provisioning step.
- the engine reads this once per user to seed keyed state; afterwards the engine's state store is authoritative and this row is a periodically-synced snapshot, not a live balance to check against.

### F. `Orders` table (DynamoDB)
```json
{
  "order_id": "ord_8923a",
  "user_id": "usr_001",
  "status": "FILLED",
  "reason": null,
  "fill_price_cents": 7811315,
  "quantity": 100000000,
  "processed_at": 1718293050140
}
```
- partition key is `order_id`; a `user_id`-and-`processed_at` secondary index gives "this user's trade history, newest first".
- same shape as the Order Result in **D**, written durably instead of only pushed to the backend. Redis holds the latest value only; this table keeps every outcome forever.

---

## 6. Implementation Phases (Roadmap)

### Phase 1: The Data Pipeline (Ingestion)
- [ ] Kafka running locally in KRaft mode.
- [ ] Python producer connecting to the chosen free feed.
- [ ] Publish normalized ticks to `market-ticks`. Handle reconnects and gaps in the source feed gracefully.
- [ ] **Completion criteria:** ticks flowing into Kafka continuously; producer survives a dropped upstream connection.

### Phase 2: Kafka Streams Processing (The Engine)
- [ ] Kafka Streams application consuming `market-ticks`.
- [ ] Keyed state per user (start with a hardcoded mock user).
- [ ] Compute `(shares × latest price) + cash` on each relevant tick and sink to a Redis hash.
- [ ] Introduce event-time + watermarks.
- [ ] **Completion criteria:** a mock portfolio's value updates live in Redis as prices move.

### Phase 3: The Frontend
- [ ] TypeScript app with `lightweight-charts`.
- [ ] Render live candlestick/line data streamed via websocket.
- [ ] Display the mock portfolio value updating in real time.
- [ ] **Completion criteria:** a human can watch a chart move and a portfolio number move with it.

### Phase 4: Order Execution
- [ ] Buy/Sell UI → HTTP POST to backend → publish to `user-orders` (backend does *not* validate affordability).
- [ ] Provision users as rows in the DynamoDB `Users` table with their starting cash; the engine reads a user's row once, on first sight, to seed keyed state.
- [ ] The engine consumes `user-orders`, joins against per-user keyed state, decides execution, adjusts cash + holdings, emits an Order Result, and appends it to the `Orders` table.
- [ ] Frontend reflects fills and rejections.
- [ ] **Completion criteria:** a user can trade, get correctly filled or rejected, and see PnL update — end to end.

### Cross-cutting: Spec-driven design with OpenAPI

Phase 4 introduces the project's only real HTTP surface: the browser POSTs an order to the backend, and the backend later pushes an Order Result back down the websocket. Everything else in this system talks over Kafka topics whose shapes are already pinned down in [Section 5](#5-data-models-json-contracts) — the HTTP boundary is the one place where two people writing two different programs have to agree on a payload by hand.

**Spec-driven design means writing that agreement down first, as an OpenAPI document, before either side is implemented** — not a diagram of the endpoint or a comment in a ticket, but a machine-readable file in the repo stating the path, the request body, the response body, and every status code the endpoint can return. The argument about whether a rejected order is a `400` or a `202` then happens once, in a pull request on that file, instead of twice in two codebases that turn out to disagree.

The endpoint is deliberately thin, because [8.1](#81-where-does-the-affordability-check-happen) puts the affordability decision in the engine, not at intake. The backend accepts an order, publishes it to `user-orders`, and returns `202 Accepted` — the outcome arrives later as an Order Result on the push channel:

```yaml
openapi: 3.1.0
info: { title: Paper Trading API, version: 0.1.0 }
paths:
  /orders:
    post:
      summary: Submit an order for asynchronous execution
      requestBody:
        required: true
        content:
          application/json:
            schema:
              type: object
              required: [order_id, user_id, ticker, action, quantity, client_time]
              properties:
                order_id:    { type: string, example: ord_8923a }
                user_id:     { type: string, example: usr_001 }
                ticker:      { type: string, example: BTC-USD }
                action:      { type: string, enum: [BUY, SELL] }
                quantity:    { type: integer, format: int64, description: base units }
                client_time: { type: integer, format: int64, description: epoch millis }
      responses:
        "202": { description: Accepted; outcome arrives as an Order Result on the push channel }
        "400": { description: Malformed order }
        "409": { description: Duplicate order_id }
```

The request body is the `user-orders` shape from [Section 5B](#b-user-order-event-user-orders), unchanged; the eventual outcome is the Order Result shape from [Section 5D](#d-order-result-engine--backend), which is worth defining as a schema in the same file even though it never comes back as an HTTP response body — it is still a contract the frontend has to parse.

For a student project the payoff is mostly discipline: you cannot write this file without deciding, up front, that a rejection is not an HTTP error and that the client generates the `order_id`. The rest is tooling — the same file feeds a mock server the frontend can build against before the backend exists, and generates typed client stubs so the TypeScript app isn't hand-rolling `fetch` calls against a shape it hopes is right. That's what lets the two sides be built in parallel.

### Cross-cutting: Testing — local and CI (GitHub Actions)

**Use [Testcontainers](https://testcontainers.com/) rather than a checked-in `docker-compose.yml`.** A compose file for humans plus separate container setup for tests means two definitions of the same stack that can quietly drift apart. Instead, define each dependency (Kafka, Redis, DynamoDB) as a Testcontainers container once and use that single definition for both the local inner loop and CI.

- **Local**: each service gets a small `TestApp` launcher — an entrypoint next to your tests that starts the real application wired to Testcontainers-managed dependencies, and that you can run straight from the IDE like a normal main method: hit run, and Kafka, Redis and DynamoDB appear, the app connects to them, and they're torn down when you stop. In Spring Boot this is literally `SpringApplication.from(Application::main).with(TestcontainersConfig.class).run(args)`; the same idea works outside the JVM.
- **DynamoDB locally** is the same story as the other two: AWS publishes an official `amazon/dynamodb-local` image, so it's one more Testcontainers container pointed at by an endpoint override. No AWS account, no credentials, no emulation gap worth worrying about at this level — the SDK calls are identical.
- **CI (GitHub Actions)**: GitHub-hosted Linux runners ship a working Docker daemon, so Testcontainers works out of the box — no Docker-in-Docker, no separate compose step, no infrastructure to provision. One job per phase's test suite, running the exact same container definitions as local dev.
- **What each phase asserts in CI**:
  - Phase 1: producer publishes a normalized tick to a Testcontainers-managed `market-ticks` topic; a test consumer reads it back and validates the schema.
  - Phase 2: seed a Testcontainers Kafka with fixture ticks, assert the engine's keyed-state valuation lands correctly in a Testcontainers Redis.
  - Phase 3: no containers needed — frontend unit/component tests against a mocked push stream.
  - Phase 4: seed a `Users` row in DynamoDB Local, publish a fixture order to Testcontainers Kafka, assert the resulting Order Result, the updated Redis state, and the row written to `Orders` — covering both a `FILLED` case and a `REJECTED_INSUFFICIENT_FUNDS` case.
- **Completion criteria:** every phase's CI job is green on a PR before merging. A phase isn't "done" on a manual check alone — its own completion criteria need an automated test proving it.

> **Note:** deployment is deliberately **not** a phase in this roadmap. It has its own section — see [Section 7](#7-deploying-to-aws).

---

## 7. Deploying to AWS

Deployment is a **four-stage ladder**, not a single target. Each stage is a complete, runnable environment, and each one changes exactly **one** thing about the stage before it. Stage 4 is the one rung with a genuine fork in it — two different answers to "what do I want to learn next?", both built on Stage 3.

| Stage | Compute | Broker | Push channel | Est. cost | What the step buys |
|---|---|---|---|---|---|
| **Stage 1** | Lambda only (zero always-on) | SQS Standard + SQS FIFO | Lambda Function URL, SSE | ~$0–1/mo | A working system for essentially nothing |
| **Stage 2** | One EC2 instance, plain processes | Self-hosted Kafka (KRaft) | Server process on that instance | ~$20–40/mo | Real Kafka semantics + real push ingestion |
| **Stage 3** | Same EC2 instance, unchanged | Amazon MSK Serverless | Same as Stage 2 | ~$550–600/mo | Someone else operates the broker |
| **Stage 4A** | EKS pods | Amazon MSK Serverless | Containerized WS/SSE server | ~$700–800/mo | Orchestration: restarts, rollouts, scaling |
| **Stage 4B** | Managed Flink app + the Stage 3 box | Amazon MSK Serverless | Same as Stage 3 | ~$740–780/mo | A real Flink engine, no orchestrator to run |

Stage 1 is explicitly throwaway: it optimizes for *cheap and fast to stand up*, not for what carries forward. Stage 2 is where the deployed system starts to match the design in [Section 4](#4-system-architecture-flow); Stages 3 and 4 keep that shape and buy operational maturity one purchase at a time. The cost column is part of the lesson — the Stage 2 to Stage 3 jump is roughly 20x for an otherwise identical system, and isolating it in a single step is the only way to see clearly what that money buys.

**4A and 4B are alternatives, not sequential rungs.** They cost about the same and they buy completely different things: 4A buys an orchestrator and changes no application code, 4B buys a real stream-processing engine and rewrites the one component the whole project is about. Nothing stops you doing both eventually — Flink runs perfectly well on Kubernetes — but pick one first, on purpose. [Choosing between them](#choosing-between-alternative-a-and-alternative-b) is its own section below, and the [Appendix](#a-is-this-the-safest-highest-value-learning-path) takes a position.

**DynamoDB is the same in all four stages, and that's the counter-lesson.** It's fully managed and billed per request with no cluster to size, so there's no self-hosted rung to start on and no managed upgrade to graduate to — the `Users` and `Orders` tables you create for Stage 1 are the tables Stage 4 uses. Kafka changes shape at every rung because its *operating model* changes; DynamoDB doesn't, because it only ever had one. Not every piece of infrastructure needs a ladder. (It can still outgrow its *data model* one day — see the Postgres note in [Section 3](#3-architecture--tech-stack) — but that's a different axis, and not one this ladder climbs.)

> **TODO — check student credits before running Stages 3/4.** Those stages are real money (~$550/mo at Stage 3, ~$700–800/mo at either Stage 4 branch) if left running. AWS Educate still exists but was scaled back in 2023: it's now aimed at "pre-professional learners" with modest promotional credits (roughly double digits to ~$100, institution-dependent, valid ~12 months), not the older $100+ grants. Check current eligibility and amounts at [aws.amazon.com/education/awseducate](https://aws.amazon.com/education/awseducate/), and check whether your school has an AWS Academy membership — that can unlock credits Educate alone won't. Either way, build and tear down with OpenTofu (below) rather than leaving Stage 3/4 running.

### Stage 1: SQS + Lambda (proof of concept)

The goal is a working end-to-end system with **no always-on compute at all** — no cluster, no control plane, no broker to keep warm. Everything is either event-driven or a static asset.

| Component | AWS service | Why |
|---|---|---|
| Market data ingestion | **EventBridge-scheduled Lambda** polling the feed every 5–30s | No persistent process to pay for |
| Tick transport | **SQS Standard queue** | Ordering isn't critical for ticks — this stage only needs the latest price per ticker |
| Order transport | **SQS FIFO queue**, `MessageGroupId = user_id` | Guarantees per-user in-order processing, so two rapid buys from one user can't both pass the cash check; different users still process in parallel |
| Tick processing | **Lambda**, wired to the ticks queue by an event source mapping (AWS polls the queue for you and invokes the function with a batch of messages) | Upserts the latest price for each ticker into a small DynamoDB `Prices` table. No stream-processing framework involved |
| Order processing | **Lambda**, event source mapping from the orders FIFO queue | Keyed read-modify-write against the user's DynamoDB `Users` row: read cash/holdings, check affordability against the latest `Prices` item, apply fill or reject, write back |
| Durable storage | **DynamoDB**, on-demand billing | `Users` and `Orders`, plus a tiny `Prices` table (`ticker` → latest `price_cents` and `event_time`). Pay-per-request with a perpetual free tier, so an idle system costs nothing |
| Backend (order intake + live push) | **Plain Lambda via a Function URL** — an HTTPS endpoint attached straight to the function, no API Gateway — pushing SSE (Server-Sent Events: a one-way HTTP stream the browser holds open) | Reads the user's row and the latest prices straight from DynamoDB on each push. Cheapest option at PoC traffic, and it skips API Gateway's per-connection charges entirely |
| Frontend | **S3 + CloudFront** | Static TypeScript build, no server needed |
| CI/CD | **GitHub Actions → SAM/CDK deploy** (all Lambda) | Single deploy path; no container registry or cluster to target |

#### What Stage 1 trades away

Treat Stage 1 as a correctness demo, not a performance demo: it proves the order/tick/valuation flow works end to end on real managed infrastructure, and proves nothing about real-time latency. Four trades make that true, and each one is also a trigger for moving to Stage 2.

**Polling instead of a live feed.** The design in [Section 4](#4-system-architecture-flow) ingests every tick the exchange pushes; a 5–30s poller ingests a sampled snapshot, so intra-interval price movement is invisible and there is no tick-level event stream to reason about. That leaves two [Section 8](#8-design-questions) questions with almost nothing to bite on — [event-time vs. processing-time (8.5)](#85-event-time-vs-processing-time-and-out-of-order-ticks) and [backpressure (8.6)](#86-backpressure) are both about ticks arriving on someone else's schedule, and here you own the schedule. It's accepted only because a persistent WebSocket client needs an always-on process, which is exactly what this stage is built to avoid.

**SQS instead of Kafka.** This is a cost-*structure* difference, not a cost-magnitude one: SQS is pay-per-request with a perpetual free tier, so an idle system costs approximately nothing, while managed Kafka bills by the cluster-hour from the moment the cluster exists. SQS FIFO also happens to give the one ordering guarantee this design depends on (below). The price is no log retention and therefore no replay, no fan-out to multiple independent consumers, and no partition/consumer-group model.

**No cache.** A cache absorbs read amplification and Stage 1 has none to absorb: ticks arrive on a schedule you control, so the whole system does a handful of reads per minute. DynamoDB answers a single-key lookup in single-digit milliseconds and charges nothing at that volume, and an in-memory tier in front of it would cost more than the entire rest of this stage's bill. Redis arrives in [Stage 2](#stage-2-real-kafka-on-one-ec2-instance), where it has something to do.

**SSE instead of WebSocket.** A bare Lambda can't hold a WebSocket connection — without API Gateway's `$connect`/`$disconnect` routing, nothing owns the connection registry — so "pure Lambda" only works if the push channel is one-way SSE. API Gateway WebSocket + Lambda is a managed alternative, but a real server process replaces it at Stage 2 either way, so the only thing worth optimizing here is what's cheapest to run right now. Lambda's 15-minute execution cap also caps how long one SSE stream stays open; the browser's `EventSource` reconnects automatically, which is fine for a PoC and not something to ship.

#### Where the affordability check lives in Stage 1

[Section 8.1](#81-where-does-the-affordability-check-happen) requires the authoritative "can this user afford this?" check to live in keyed state rather than at order intake, and in Stage 1 the order Lambda owns that state. SQS FIFO's `MessageGroupId = user_id` serializes one user's orders into a single in-flight message group, so no two invocations for the same user run concurrently; within an invocation the Lambda does the read-modify-write a Kafka Streams state store would have done — read cash and holdings, price the order against the latest `Prices` item, apply the fill or the rejection, write the row back — and appends the outcome to `Orders` before returning, so the audit trail and the balance change happen in the same place. Same correctness property (per-key serialization), different mechanism: SQS message groups instead of Kafka partitions and consumer groups.

There is no bootstrap step here, because there is no separate state to bootstrap *into* — with no cache and no engine, the `Users` row **is** the keyed state. That changes at Stage 2, and it's exactly the tension [8.1](#81-where-does-the-affordability-check-happen) asks about.

> **Note:** Kafka Streams is **not** used in Stage 1, and no amount of packaging would fix that. It needs a long-lived process that owns its consumer-group membership, its local RocksDB state directory and its changelog topics; Lambda instances are ephemeral and invocation-scoped, so there is no stable process to own any of them. This is the one place in the ladder where the application code genuinely differs.

#### Running Stage 1 locally

Both of Stage 1's stateful services emulate cleanly: SQS and DynamoDB each have a Testcontainers module, and Testcontainers' LocalStack module covers both in one container if you'd rather run one than two. Wire them into the same `TestApp` launcher from [Section 6](#6-implementation-phases-roadmap) and the inner loop is unchanged. Lambda itself needs no emulation — a handler is just a function, so tests call it directly with a fixture event.

#### Stage 1 cost

**Stage 1 costs essentially nothing at hobby scale.** Every service here is pay-per-request with a perpetual free tier that this traffic level sits comfortably inside, and nothing bills a minimum just for existing — the direct payoff of no always-on compute and no cache.

| Service | Est. monthly cost | Why |
|---|---|---|
| Lambda (poller, tick, order, SSE) | $0 | Free tier covers hobby-scale traffic |
| SQS (2 queues) | $0 | Free tier |
| EventBridge Scheduler | $0 | Free tier |
| DynamoDB (on-demand) | $0 | Free tier; a few hundred reads/writes a day is nothing |
| S3 + CloudFront | ~$0–1 | Free tier covers a small static bundle |
| **Total** | **~$0–1/month** | |

Two caveats: Lambda's free tier is denominated in GB-seconds and an open SSE stream bills for the whole time it's open, so a browser tab left open for a month eats a real chunk of the allowance; and SQS event source mappings long-poll around the clock, so "no traffic" isn't literally "no billed requests" (still cents). If you want a literal $0, drop CloudFront — it's there for a CDN and HTTPS on a custom domain, neither of which a student project needs — and serve the same bundle from S3 static website hosting alone. You get an ugly HTTP-only S3 URL, which is a fine trade for a PoC.

- [ ] **Completion criteria:** a push to `main` reaches a running AWS environment via GitHub Actions with no manual console steps, and the Phase 4 order-execution flow works end to end against the deployed stack, at effectively zero dollars per month at PoC traffic levels.

#### Stage 1 diagram

```mermaid
%%{init: {"theme": "dark"}}%%
graph TD
    subgraph INGEST["📡 Market Data Ingestion"]
        Sched[/"⏰ EventBridge Schedule<br>every 5-30s"/]
        Poller["🐍 Poller Lambda<br>REST poll, not WS push"]
    end

    subgraph QUEUES["📨 Amazon SQS"]
        QTicks(["📈 SQS Standard<br>market ticks"])
        QOrders(["🧾 SQS FIFO<br>group id is user id"])
    end

    subgraph CORE["🧠 Serverless Core"]
        LTick{{"⚙️ Tick Lambda<br>upserts latest price"}}
        LOrder{{"⚙️ Order Lambda<br>affordability, read-mod-write"}}
        DDB1[("📒 DynamoDB<br>Users, Orders, Prices")]
    end

    subgraph CLIENT["💻 Client Layer"]
        Push["🔌 Lambda Function URL<br>SSE response streaming"]
        CDN["🌐 CloudFront + S3<br>static TypeScript build"]
        UI["🖥️ Browser<br>TradingView charts"]
    end

    Sched -->|"invoke on schedule"| Poller
    Poller -->|"publish ticks"| QTicks
    QTicks -->|"event source mapping"| LTick
    LTick -->|"latest price item"| DDB1
    UI -->|"submit order, HTTP POST"| Push
    Push -->|"send message"| QOrders
    QOrders -->|"in order per user"| LOrder
    DDB1 -->|"read user and price"| LOrder
    LOrder -->|"apply fill, append order"| DDB1
    DDB1 -.->|"read latest state"| Push
    Push -->|"SSE live push"| UI
    CDN -->|"serve static app"| UI

    classDef feed fill:#0d47a1,stroke:#82b1ff,stroke-width:2px,color:#ffffff
    classDef producer fill:#1565c0,stroke:#82b1ff,stroke-width:2px,color:#ffffff
    classDef topic fill:#00897b,stroke:#80cbc4,stroke-width:2px,color:#ffffff
    classDef compute fill:#5e35b1,stroke:#b39ddb,stroke-width:3px,color:#ffffff
    classDef durable fill:#ad1457,stroke:#f48fb1,stroke-width:2px,color:#ffffff
    classDef client fill:#e65100,stroke:#ffcc80,stroke-width:2px,color:#ffffff

    class Sched feed
    class Poller producer
    class QTicks,QOrders topic
    class LTick,LOrder compute
    class DDB1 durable
    class Push,CDN,UI client

    linkStyle 0,1,2 stroke:#42a5f5,stroke-width:2px
    linkStyle 4,5,6 stroke:#ff7043,stroke-width:2px
    linkStyle 3,7,8,10,11 stroke:#66bb6a,stroke-width:2px
    linkStyle 9 stroke:#ffd54f,stroke-width:2px
```

### Stage 2: Real Kafka on one EC2 instance

Stage 1 proved the flow works. It did not give you Kafka. Stage 2 swaps SQS for **actual Kafka in KRaft mode**, running as an ordinary process on a single cheap EC2 instance — a `t3.small` is enough. The Kafka Streams engine and the market-data producer run as two more processes on that same box, kept alive by `systemd` (Linux's service manager), or just `nohup`'d if you want to skip even that. No managed broker, no containers, no orchestrator: one instance, a few processes. That crudeness is the point — this stage changes the *messaging model* and only what that change directly forces, so nothing incidental can take credit for what improves.

**Move here when one of Stage 1's accepted trades stops being acceptable:**

- a second consumer needs the same tick stream, which SQS's one-reader-per-message model rules out;
- replay matters — depth extension [10.3](#10-possible-depth-extensions) (historical replay/backtesting) needs a log you can rewind;
- you want a partition/consumer-group model: per-partition parallelism, a consumer-lag metric, offsets to reason about exactly-once with;
- true push ingestion matters more than the convenience of a schedule you control;
- the Lambda push channel hits its 15-minute, concurrency, or payload-size ceiling.

Three things change as a direct result. **Ingestion goes back to a real WebSocket client**, because there is finally a long-lived process to host it: the producer holds an open connection to the exchange exactly as in [Section 4](#4-system-architecture-flow) and ingests every tick instead of a 5–30s sample, which is what turns the event-time and backpressure questions in [Section 8](#8-design-questions) into answerable ones. **The backend moves onto the instance**, because once you're paying for an always-on box there's no reason to keep a Function URL that can't hold a WebSocket and times out at 15 minutes. And **Redis appears**, because push ingestion creates the read amplification Stage 1 didn't have: every tick on a held ticker forces a portfolio recompute for every user holding it, and every recompute needs that user's cash and holdings plus the ticker's latest price. Pointed at DynamoDB that's the same few items read thousands of times a second, billed per request, with no new information in any of it. This is where a cache earns its place rather than where it happens to already be.

The cache itself is **Amazon ElastiCache Serverless** on the Valkey engine — Valkey being the open-source fork of Redis, same wire protocol, so neither the client code nor the Redis you run locally changes. Serverless because there are no nodes to size, and Valkey rather than Redis OSS because its minimum metered storage is roughly 10× smaller, which at this scale is the difference between ~$5–10/month and ~$60.

| Component | Where it runs | Why |
|---|---|---|
| Kafka (KRaft mode) | Process on the EC2 instance | Real log, real partitions, real consumer groups — and no cluster-hour bill |
| Market feed producer | Process on the same instance | Persistent WebSocket, back to true push ingestion |
| Stream engine | Process on the same instance | The long-lived process Kafka Streams needs, which Stage 1 couldn't give it |
| Backend | Process on the same instance | Real WebSocket/SSE server, no 15-minute cap |
| Redis | **Amazon ElastiCache Serverless**, Valkey engine | **New at this stage** — absorbs the per-tick recompute reads that push ingestion creates |
| Durable storage | **DynamoDB** | `Users` and `Orders` unchanged from Stage 1. The engine now seeds keyed state from a `Users` row once per user instead of treating that row as live state, and Stage 1's `Prices` table goes away — latest prices live in Redis |
| Frontend | **S3 + CloudFront** | Unchanged from Stage 1 |
| CI/CD | **GitHub Actions → build artifact → SSM restart** | SSM is AWS Systems Manager, which runs a command on the instance without SSH. No registry or cluster to target yet |

**What gets rewritten here:** the tick and order Lambdas dissolve into the Kafka Streams topology, and Stage 1's Function URL becomes a real server. That's the accepted price of optimizing Stage 1 for "cheap PoC" rather than "avoid rework" — paid knowingly, once, and it's the last rewrite in the ladder. The frontend, the `Users`/`Orders` data model, and the IAM/OIDC/OpenTofu skeleton all carry forward untouched.

#### Running Stage 2 locally

Nothing new to set up: Stage 2 is what you have been running on your machine all along, just moved onto a cheap EC2 box. Real Kafka via Testcontainers, real Redis, DynamoDB Local, the same `TestApp` launcher from [Section 6](#6-implementation-phases-roadmap), no AWS-specific emulation anywhere in the loop — local and deployed are finally the same system, which is the appeal of this rung.

#### Stage 2 cost

**Stage 2's bill is one instance plus the new cache.** Nothing here charges you for existing except the EC2 hours, its disk, and ElastiCache's minimum metered storage — the first managed-service floor in the ladder, and a small one.

| Service | Est. monthly cost | Why |
|---|---|---|
| EC2 `t3.small`, on-demand 24/7 | ~$15 | Runs Kafka, the engine, the producer, and the backend |
| EBS volume, ~20 GB gp3 | ~$2 | Kafka log segments need real disk |
| ElastiCache Serverless — Valkey | ~$5–10 | New at this stage; no free tier, but a low minimum floor |
| ElastiCache Serverless — Redis OSS (avoid) | ~$60 | Same idea, ~10x higher minimum floor |
| DynamoDB (on-demand) | $0 | Unchanged from Stage 1 |
| S3 + CloudFront | ~$0–1 | Unchanged from Stage 1 |
| **Total (Valkey)** | **~$20–40/month** | Scales with instance size, not with traffic |

A `t3.small` (2 vCPU, 2 GiB) is genuinely tight for a JVM broker plus a JVM Streams app; if it thrashes, `t3.medium` roughly doubles the compute line and still lands well under $50. What you're giving up is high availability: if the box dies, the broker, the engine and the backend die with it, and Kafka's replication factor is stuck at 1 because there's only one broker. Patching, restarts, disk-full and JVM tuning are all yours. That operational burden is exactly what Stage 3 pays to remove.

#### Stage 2 diagram

```mermaid
%%{init: {"theme": "dark"}}%%
graph TD
    subgraph FEED2["📡 External Market Feed"]
        Src2[/"🌐 Live Market Feed<br>Coinbase WS, 24-7 crypto"/]
    end

    subgraph BOX2["🖥️ One EC2 box, t3.small"]
        Prod2["🐍 Producer process<br>systemd, persistent WS"]
        Kaf2(["📈 Kafka in KRaft mode<br>market-ticks, user-orders"])
        Eng2{{"⚙️ Kafka Streams process<br>RocksDB state, one node"}}
        Api2["🔌 Backend process<br>WebSocket or SSE server"]
    end

    subgraph MANAGED2["☁️ Managed AWS services"]
        Cache2[("💾 ElastiCache Serverless<br>latest valuations")]
        DDB2[("📒 DynamoDB<br>Users + Orders tables")]
        Web2["🖥️ CloudFront + S3<br>TypeScript frontend"]
    end

    Src2 -->|"live ticks"| Prod2
    Prod2 -->|"publish JSON"| Kaf2
    Kaf2 -->|"tick and order streams"| Eng2
    Web2 -->|"submit order, HTTP POST"| Api2
    Api2 -->|"publish order"| Kaf2
    Eng2 -->|"execution + PnL"| Cache2
    Cache2 -->|"pub/sub"| Api2
    Eng2 -.->|"fill or reject"| Api2
    Api2 -->|"live push"| Web2
    DDB2 -->|"bootstrap user state"| Eng2
    Eng2 -->|"durable order history"| DDB2

    classDef feed fill:#0d47a1,stroke:#82b1ff,stroke-width:2px,color:#ffffff
    classDef producer fill:#1565c0,stroke:#82b1ff,stroke-width:2px,color:#ffffff
    classDef topic fill:#00897b,stroke:#80cbc4,stroke-width:2px,color:#ffffff
    classDef compute fill:#5e35b1,stroke:#b39ddb,stroke-width:3px,color:#ffffff
    classDef store fill:#2e7d32,stroke:#a5d6a7,stroke-width:2px,color:#ffffff
    classDef durable fill:#ad1457,stroke:#f48fb1,stroke-width:2px,color:#ffffff
    classDef client fill:#e65100,stroke:#ffcc80,stroke-width:2px,color:#ffffff

    class Src2 feed
    class Prod2 producer
    class Kaf2 topic
    class Eng2 compute
    class Cache2 store
    class DDB2 durable
    class Api2,Web2 client

    linkStyle 0,1,2 stroke:#42a5f5,stroke-width:2px
    linkStyle 3,4 stroke:#ff7043,stroke-width:2px
    linkStyle 5,6,8,9,10 stroke:#66bb6a,stroke-width:2px
    linkStyle 7 stroke:#ffd54f,stroke-width:2px
```

### Stage 3: Managed Kafka with Amazon MSK

Stage 2 works, but you are now a Kafka operator. Stage 3 changes exactly one thing: the broker moves off your instance and onto **Amazon MSK Serverless**. The producer, the engine and the backend stay precisely where they are — same instance, same `systemd` units, same code. The only edit is the bootstrap-servers address and the IAM/SASL client config (SASL is the authentication handshake built into the Kafka protocol; MSK backs it with IAM, so the client signs in with the instance's role instead of a password). No Kubernetes yet. Serverless rather than provisioned, because there are no brokers to size, no partition-count capacity to plan and no storage to pre-provision — and at this traffic level a small provisioned cluster isn't meaningfully cheaper anyway.

**Move here when any of these becomes real:**

- Broker patching, version upgrades, and disk-full incidents are eating time you wanted to spend on the engine.
- You need replication factor > 1. A single-broker Kafka loses committed data when that instance dies, which quietly undermines the exactly-once story in [8.3](#83-exactly-once-vs-at-least-once-for-orders).
- Topic history should survive rebuilding the compute, so a `tofu apply` on the instance doesn't wipe the log.

| Component | Where it runs | Why |
|---|---|---|
| Kafka | **Amazon MSK Serverless** | Same protocol as local and Stage 2 Kafka, so no producer/consumer code changes |
| Producer, engine, backend | Unchanged on the EC2 instance | This stage isolates the broker — nothing else moves |
| Redis, DynamoDB, frontend, CI/CD | Unchanged from Stage 2 | Still ElastiCache, still the same two DynamoDB tables, still S3 + CloudFront, still artifact-and-restart |

#### Running Stage 3 locally

Identical to Stage 2 — MSK speaks the standard Kafka wire protocol, so local dev is still just Testcontainers' Kafka module and the same `TestApp` launcher from [Section 6](#6-implementation-phases-roadmap). The MSK-specific parts (IAM auth, VPC placement, the bootstrap-servers address) are connection configuration, not behavior your application logic can observe — and if a change is only visible in a client config file, it doesn't belong in your local stack.

#### Stage 3 cost

**This is where the bill stops being a rounding error.** MSK bills by the cluster-hour from the moment the cluster exists, before a single byte flows — no free tier, no scale-to-zero.

| Service | Est. monthly cost | Why |
|---|---|---|
| MSK Serverless (Kafka) | ~$550 | The cluster-hour charge described above |
| EC2 `t3.small` + EBS | ~$17 | Unchanged from Stage 2 |
| ElastiCache Serverless — Valkey | ~$5–10 | Unchanged from Stage 2 |
| DynamoDB (on-demand) | $0 | Unchanged from Stage 1 |
| S3 + CloudFront | ~$0–1 | Unchanged from Stage 2 |
| **Total** | **~$550–600/month** | Almost entirely MSK's fixed floor |

~$15/month of Kafka became ~$550/month of Kafka, with identical topics and identical client code. What you bought is that nobody has to patch, resize or resurrect a broker at 2am — a defensible purchase for a business and a bad one for a student project, which is exactly why Stage 2 exists as its own rung. Because the floor exists whether or not traffic flows, this is also where `tofu destroy` between working sessions starts to matter (see [OpenTofu](#shared-infrastructure-as-code-with-opentofu) below).

#### Stage 3 diagram

```mermaid
%%{init: {"theme": "dark"}}%%
graph TD
    subgraph FEED3["📡 External Market Feed"]
        Src3[/"🌐 Live Market Feed<br>Coinbase WS, 24-7 crypto"/]
    end

    subgraph BOX3["🖥️ Same EC2 box as Stage 2"]
        Prod3["🐍 Producer process<br>systemd, persistent WS"]
        Eng3{{"⚙️ Kafka Streams process<br>RocksDB state, one node"}}
        Api3["🔌 Backend process<br>WebSocket or SSE server"]
    end

    subgraph MSK3["📨 Amazon MSK Serverless"]
        T3T(["📈 market-ticks<br>keyed by ticker"])
        T3O(["🧾 user-orders<br>keyed by user"])
    end

    subgraph MANAGED3["☁️ Managed AWS services"]
        Cache3[("💾 ElastiCache Serverless<br>latest valuations")]
        DDB3[("📒 DynamoDB<br>Users + Orders tables")]
        Web3["🖥️ CloudFront + S3<br>TypeScript frontend"]
    end

    Src3 -->|"live ticks"| Prod3
    Prod3 -->|"publish JSON"| T3T
    T3T -->|"tick stream"| Eng3
    Web3 -->|"submit order, HTTP POST"| Api3
    Api3 -->|"publish order"| T3O
    T3O -->|"order stream"| Eng3
    Eng3 -->|"execution + PnL"| Cache3
    Cache3 -->|"pub/sub"| Api3
    Eng3 -.->|"fill or reject"| Api3
    Api3 -->|"live push"| Web3
    DDB3 -->|"bootstrap user state"| Eng3
    Eng3 -->|"durable order history"| DDB3

    classDef feed fill:#0d47a1,stroke:#82b1ff,stroke-width:2px,color:#ffffff
    classDef producer fill:#1565c0,stroke:#82b1ff,stroke-width:2px,color:#ffffff
    classDef topic fill:#00897b,stroke:#80cbc4,stroke-width:2px,color:#ffffff
    classDef compute fill:#5e35b1,stroke:#b39ddb,stroke-width:3px,color:#ffffff
    classDef store fill:#2e7d32,stroke:#a5d6a7,stroke-width:2px,color:#ffffff
    classDef durable fill:#ad1457,stroke:#f48fb1,stroke-width:2px,color:#ffffff
    classDef client fill:#e65100,stroke:#ffcc80,stroke-width:2px,color:#ffffff

    class Src3 feed
    class Prod3 producer
    class T3T,T3O topic
    class Eng3 compute
    class Cache3 store
    class DDB3 durable
    class Api3,Web3 client

    linkStyle 0,1,2 stroke:#42a5f5,stroke-width:2px
    linkStyle 3,4,5 stroke:#ff7043,stroke-width:2px
    linkStyle 6,7,9,10,11 stroke:#66bb6a,stroke-width:2px
    linkStyle 8 stroke:#ffd54f,stroke-width:2px
```

### Stage 4, Alternative A: Kubernetes with EKS

*One of two branches off Stage 3. This one buys orchestration and leaves the engine alone. The other, [Alternative B](#stage-4-alternative-b-managed-flink-no-kubernetes), does the opposite.*

Alternative A lifts the three long-lived processes off the EC2 instance and runs them as containers on **EKS**. MSK, ElastiCache, and the frontend are unchanged from Stage 3, and no application code changes — the one new idea here is **orchestration**. This is where the deployed system finally matches [Section 4](#4-system-architecture-flow) in shape as well as in semantics.

**Move here when any of these becomes real:**

- You want more than one engine instance, and something has to place, restart, and rebalance them.
- A process dying at 3am should restart itself rather than wait for you to notice.
- Rolling deploys, health checks, and per-service resource limits are worth more than the simplicity of `systemd` on one box.
- The single instance is a single point of failure you no longer want to explain away.

**There is no ECS or Fargate stage in between.** The obvious-looking ladder is single instance → managed containers → Kubernetes, but since Kubernetes is the destination anyway, an ECS stage would just be a throwaway environment to learn and discard on the way there. When you finally reach for an orchestrator, pick the one you're going to keep. (If it later turns out the project needs exactly one long-lived container and nothing else, ECS's smaller operational surface is worth reconsidering.)

| Component | AWS service | Notes |
|---|---|---|
| Market feed ingestion | **EKS pod** (persistent WebSocket client) | Same process as Stage 2/3, now a container Kubernetes restarts for you |
| Kafka | **Amazon MSK Serverless** | Unchanged from Stage 3 |
| Stream engine | **EKS pod** running the Kafka Streams app | The same long-lived process as Stage 2, now scheduled and rescheduled by Kubernetes |
| Redis | **Amazon ElastiCache Serverless** | Unchanged since Stage 2 |
| Durable storage | **DynamoDB** | The same two tables as Stage 1, four stages later |
| Backend | **EKS pod** — containerized WebSocket/SSE server | Same server written in Stage 2, now in an image |
| Frontend | **S3 + CloudFront** | Unchanged since Stage 1 |
| CI/CD | **GitHub Actions → ECR image push → EKS rollout** | ECR is AWS's container registry; only the deploy target changes |

**Nothing gets rewritten at this stage** — the producer, engine and backend are the same programs from Stage 2, now packaged as images. If the engine ever outgrows Kafka Streams (see [Section 3](#3-architecture--tech-stack)), swapping the single engine pod for a Flink JobManager + TaskManager pair on this same cluster changes nothing else in the diagram — which is how you'd end up with both branches at once, having learned Kubernetes first.

**On lock-in:** MSK, EKS and ElastiCache are AWS-branded, but what you actually built is portable. Kafka Streams (or Flink) speaks the standard Kafka wire protocol, so pointing it at Confluent Cloud or a self-managed cluster is a config change, not a code change, and EKS manifests are just Kubernetes manifests, which run on any conformant distribution. The lock-in is real but shallow: it's in the ops and hosting layer, not in the application.

#### Running Alternative A locally

At the application level nothing changes: the producer, engine and backend are the same programs, tested the same way, against the same Testcontainers stack from [Section 6](#6-implementation-phases-roadmap). What's new is the orchestration layer, and if you want to exercise *that* — manifests, health probes, resource limits, a rolling deploy — run a local Kubernetes cluster with `kind` or `minikube` and apply the manifests there. Keep the two loops separate: `kind` tests deployment configuration, Testcontainers tests code.

#### Alternative A cost

**Alternative A stacks a fixed compute floor on top of Stage 3's broker floor.** The EKS control plane bills by the hour whether or not anything is scheduled, and pods in a private subnet need a NAT gateway — a managed box that lets machines without public IPs make outbound internet connections — to reach the exchange.

| Service | Est. monthly cost | Why |
|---|---|---|
| MSK Serverless (Kafka) | ~$550 | Unchanged from Stage 3 |
| EKS control plane | ~$70 | New: flat hourly charge per cluster |
| Worker node(s) | ~$30–60 | New: replaces Stage 3's single `t3.small`; depends on size and count |
| NAT gateway | ~$30 | New: needed for private-subnet pods to reach the internet |
| ElastiCache Serverless | ~$5–60 | Same Valkey-vs-Redis-OSS floor as Stage 2 |
| DynamoDB (on-demand) | $0 | Unchanged since Stage 1 |
| S3 + CloudFront | ~$0–1 | Unchanged since Stage 1 |
| **Total** | **~$700–800/month** | ~$150–200 over Stage 3, all of it orchestration overhead |

The mitigation is lifecycle, not architecture: because [OpenTofu](#shared-infrastructure-as-code-with-opentofu) provisions the whole stage, create it at the start of a working session and destroy it at the end, and an eight-hour session costs single-digit dollars. The tradeoff is that topic data doesn't survive a teardown, and this branch stops being something you can leave running and send people a link to. Leave the DynamoDB tables out of the destroy/apply cycle, though — they cost nothing idle, and keeping user accounts and order history across sessions is exactly what a durable store is for.

One trap worth naming: letting the cluster's Kubernetes version age out of standard support multiplies the EKS control-plane charge six-fold in exchange for nothing. Check current numbers on the [AWS pricing pages](https://aws.amazon.com/pricing/) before budgeting — they change and they vary by region.

#### Alternative A diagram

```mermaid
%%{init: {"theme": "dark"}}%%
graph TD
    subgraph INGEST2["📡 Market Data Ingestion, EKS"]
        Feed[/"🌐 Live Market Feed<br>Coinbase WS, 24-7 crypto"/]
        Prod["🐍 Producer Pod<br>persistent WebSocket"]
    end

    subgraph MSK["📨 Amazon MSK Serverless"]
        TTicks(["📈 market-ticks<br>keyed by ticker"])
        TOrders(["🧾 user-orders<br>keyed by user"])
    end

    subgraph CORE2["🧠 Stream Processing Core"]
        Eng{{"⚙️ Kafka Streams engine<br>EKS pod, RocksDB state"}}
        Store[("💾 ElastiCache Serverless<br>latest valuations")]
        DDB4[("📒 DynamoDB<br>Users + Orders tables")]
    end

    subgraph CLIENT2["💻 Client Layer"]
        Api["🔌 Backend Pod on EKS<br>WebSocket or SSE server"]
        Web["🖥️ CloudFront + S3<br>TypeScript frontend"]
    end

    Feed -->|"live ticks"| Prod
    Prod -->|"publish JSON"| TTicks
    TTicks -->|"tick stream"| Eng
    Web -->|"submit order, HTTP POST"| Api
    Api -->|"publish order"| TOrders
    TOrders -->|"order stream"| Eng
    Eng -->|"execution + PnL"| Store
    Store -->|"pub/sub"| Api
    Eng -.->|"fill or reject"| Api
    Api -->|"live push"| Web
    DDB4 -->|"bootstrap user state"| Eng
    Eng -->|"durable order history"| DDB4

    classDef feed fill:#0d47a1,stroke:#82b1ff,stroke-width:2px,color:#ffffff
    classDef producer fill:#1565c0,stroke:#82b1ff,stroke-width:2px,color:#ffffff
    classDef topic fill:#00897b,stroke:#80cbc4,stroke-width:2px,color:#ffffff
    classDef compute fill:#5e35b1,stroke:#b39ddb,stroke-width:3px,color:#ffffff
    classDef store fill:#2e7d32,stroke:#a5d6a7,stroke-width:2px,color:#ffffff
    classDef durable fill:#ad1457,stroke:#f48fb1,stroke-width:2px,color:#ffffff
    classDef client fill:#e65100,stroke:#ffcc80,stroke-width:2px,color:#ffffff

    class Feed feed
    class Prod producer
    class TTicks,TOrders topic
    class Eng compute
    class Store store
    class DDB4 durable
    class Api,Web client

    linkStyle 0,1,2 stroke:#42a5f5,stroke-width:2px
    linkStyle 3,4,5 stroke:#ff7043,stroke-width:2px
    linkStyle 6,7,9,10,11 stroke:#66bb6a,stroke-width:2px
    linkStyle 8 stroke:#ffd54f,stroke-width:2px
```

### Stage 4, Alternative B: Managed Flink (no Kubernetes)

*The other branch off Stage 3. This one buys a real stream-processing engine and never introduces a container orchestrator at all.*

[Section 3](#3-architecture--tech-stack) argues for Kafka Streams first and Flink later. Alternative B is "later." It replaces the Kafka Streams process with a genuine Apache Flink application running on **Amazon Managed Service for Apache Flink** — the service formerly called Kinesis Data Analytics for Apache Flink — reading from and writing to the same MSK topics Stage 3 already created. AWS runs the JobManager and TaskManagers, handles scaling and restarts, and takes savepoints on request. There is no cluster, no EKS, no Fargate, and no manifests: you upload a JAR to S3, point an application at it, and start it.

The Stage 3 EC2 instance stays exactly where it is, minus one process. The producer still needs a long-lived host for its WebSocket connection and the backend still needs to be a server, so both keep running under `systemd` on the same `t3.small`. The only thing that leaves the box is the engine.

**Move here when any of these becomes real:**

- You actually want Flink for Flink's reasons — savepoints you can rewind to, the SQL API, richer windowing, an operational web UI — rather than for orchestration reasons.
- Kafka Streams' coarse error handling or lack of an operational UI ([Section 3](#3-architecture--tech-stack)) has started costing you debugging time.
- Depth extension [10.3](#10-possible-depth-extensions) (historical replay/backtesting) is on the table, and Flink's savepoint model is a much more direct fit than rebuilding state from changelog topics.
- You want the stream-processing skill itself, and learning Kubernetes on the way there feels like a detour rather than a bonus.

| Component | AWS service | Notes |
|---|---|---|
| Market feed ingestion | Unchanged process on the Stage 3 EC2 instance | Still a persistent WebSocket client under `systemd` |
| Kafka | **Amazon MSK Serverless** | Unchanged from Stage 3; Flink consumes and produces over the standard Kafka connector |
| Stream engine | **Amazon Managed Service for Apache Flink** | **The only thing that changes.** A real Flink job, VPC-attached to reach MSK, with managed checkpoints and savepoints |
| Redis | **Amazon ElastiCache Serverless** | Unchanged since Stage 2; Flink writes valuations to it via an async sink |
| Durable storage | **DynamoDB** | The same two tables as Stage 1 |
| Backend | Unchanged process on the Stage 3 EC2 instance | Same server, same box, same `systemd` unit |
| Frontend | **S3 + CloudFront** | Unchanged since Stage 1 |
| CI/CD | **GitHub Actions → JAR to S3 → update + restart application** | No container registry, no cluster to target |

**What gets rewritten here:** the engine, and only the engine. Kafka Streams' DSL and Flink's DataStream API solve the same problems with different vocabulary — `KTable` and state stores become keyed state and `ProcessFunction`, `EXACTLY_ONCE_V2` becomes Flink's checkpointing plus a two-phase-commit sink, grace periods become watermark strategies with allowed lateness. Every question in [Section 8](#8-design-questions) still has an answer; the answers are just spelled differently. Nothing else in the system notices — the topics, the JSON contracts, the Redis keys and the DynamoDB tables are all untouched. That is the mirror image of Alternative A, which rewrites nothing and rehosts everything.

#### Running Alternative B locally

Flink runs locally without AWS: a Flink job started from your IDE spins up a local execution environment in-process, and Testcontainers still supplies Kafka, Redis and DynamoDB Local exactly as in [Section 6](#6-implementation-phases-roadmap). The `TestApp` launcher pattern carries over — the entrypoint just constructs a `StreamExecutionEnvironment` instead of a `KafkaStreams` instance. What you cannot exercise locally is the managed service's own behavior: KPU autoscaling, its snapshot lifecycle, and IAM/VPC connectivity to MSK. Those are deployment configuration, so test them on the deployed application, not on your laptop.

#### Alternative B cost

**Managed Flink bills by KPU-hour — a Kinesis Processing Unit is 1 vCPU and 4 GB of memory — plus running application storage.** The trap is that AWS charges **one extra KPU per application for orchestration**, so the smallest possible always-on Flink job bills two KPUs, not one. Storage is allocated at 50 GB per application KPU.

| Service | Est. monthly cost | Why |
|---|---|---|
| MSK Serverless (Kafka) | ~$550 | Unchanged from Stage 3 |
| Managed Service for Apache Flink | ~$165 | 2 billed KPUs (1 application + 1 orchestration) × 730 h × $0.11/KPU-hour = ~$161, plus 50 GB running application storage at $0.10/GB-month |
| EC2 `t3.small` + EBS | ~$17 | Still hosts the producer and the backend |
| ElastiCache Serverless — Valkey | ~$5–10 | Unchanged from Stage 2 |
| DynamoDB (on-demand) | $0 | Unchanged since Stage 1 |
| S3 + CloudFront | ~$0–1 | Unchanged since Stage 1 |
| **Total** | **~$740–780/month** | ~$190 over Stage 3, essentially all of it the Flink application |

Rates are US East (N. Virginia) as of 2026 and vary by region; snapshots add $0.023/GB-month, which is cents at this scale. Note that this lands within noise of Alternative A's ~$700–800: **the fork is not a cost decision.** The same lifecycle discipline applies either way — a Flink application that is stopped bills no KPU-hours, so `tofu destroy` between sessions (or simply stopping the application) is what keeps this affordable, and the ten-minute minimum charge per start means stop/start cycles during development are effectively free.

#### Alternative B diagram

```mermaid
%%{init: {"theme": "dark"}}%%
graph TD
    subgraph FEED5["📡 External Market Feed"]
        Src5[/"🌐 Live Market Feed<br>Coinbase WS, 24-7 crypto"/]
    end

    subgraph BOX5["🖥️ Stage 3 EC2 box, no engine"]
        Prod5["🐍 Producer process<br>systemd, persistent WS"]
        Api5["🔌 Backend process<br>WebSocket or SSE server"]
    end

    subgraph MSK5["📨 Amazon MSK Serverless"]
        T5T(["📈 market-ticks<br>keyed by ticker"])
        T5O(["🧾 user-orders<br>keyed by user"])
    end

    subgraph FLINK5["⚡ Amazon Managed Flink"]
        Eng5{{"⚙️ Apache Flink app<br>KPUs, savepoints<br>no cluster to operate"}}
    end

    subgraph MANAGED5["☁️ Managed AWS services"]
        Cache5[("💾 ElastiCache Serverless<br>latest valuations")]
        DDB5[("📒 DynamoDB<br>Users + Orders tables")]
        Web5["🖥️ CloudFront + S3<br>TypeScript frontend"]
    end

    Src5 -->|"live ticks"| Prod5
    Prod5 -->|"publish JSON"| T5T
    T5T -->|"tick stream"| Eng5
    Web5 -->|"submit order, HTTP POST"| Api5
    Api5 -->|"publish order"| T5O
    T5O -->|"order stream"| Eng5
    Eng5 -->|"execution + PnL"| Cache5
    Cache5 -->|"pub/sub"| Api5
    Eng5 -.->|"fill or reject"| Api5
    Api5 -->|"live push"| Web5
    DDB5 -->|"bootstrap user state"| Eng5
    Eng5 -->|"durable order history"| DDB5

    classDef feed fill:#0d47a1,stroke:#82b1ff,stroke-width:2px,color:#ffffff
    classDef producer fill:#1565c0,stroke:#82b1ff,stroke-width:2px,color:#ffffff
    classDef topic fill:#00897b,stroke:#80cbc4,stroke-width:2px,color:#ffffff
    classDef compute fill:#5e35b1,stroke:#b39ddb,stroke-width:3px,color:#ffffff
    classDef store fill:#2e7d32,stroke:#a5d6a7,stroke-width:2px,color:#ffffff
    classDef durable fill:#ad1457,stroke:#f48fb1,stroke-width:2px,color:#ffffff
    classDef client fill:#e65100,stroke:#ffcc80,stroke-width:2px,color:#ffffff

    class Src5 feed
    class Prod5 producer
    class T5T,T5O topic
    class Eng5 compute
    class Cache5 store
    class DDB5 durable
    class Api5,Web5 client

    linkStyle 0,1,2 stroke:#42a5f5,stroke-width:2px
    linkStyle 3,4,5 stroke:#ff7043,stroke-width:2px
    linkStyle 6,7,9,10,11 stroke:#66bb6a,stroke-width:2px
    linkStyle 8 stroke:#ffd54f,stroke-width:2px
```

### Choosing between Alternative A and Alternative B

Both branches start from Stage 3 and produce a working system. They are not the same purchase.

| | **4A: EKS** | **4B: Managed Flink** |
|---|---|---|
| **What it buys** | An orchestrator: restarts, rollouts, health checks, horizontal scaling | A real stream-processing engine: savepoints, advanced windowing, Flink's SQL API and web UI |
| **Application code** | Unchanged — the same three programs, containerized | The engine is rewritten; everything else is untouched |
| **What you operate** | A Kubernetes control plane, manifests, networking, node groups | Nothing. Upload a JAR, start the application |
| **Reach** | General-purpose — the same cluster can also run the backend, the producer, a Grafana stack, or anything the project ever needs | Single-purpose — it runs Flink jobs and nothing else |
| **Portability** | Manifests are a portable API standard; they run on any conformant Kubernetes | Tied to one AWS product, though the Flink job itself is portable Apache Flink |
| **Main cost** | You have to learn and operate Kubernetes before you get anything running | You skip the orchestrator entirely, and skip learning it |

**The honest tension is this.** If Flink is the only reason you ever needed an orchestrator, Alternative A makes you learn a whole distributed system just to schedule one long-lived process — Alternative B gets you to the actual stream-processing upgrade immediately, with no Kubernetes in the way.

**The counterweight is transferability.** Kubernetes is a general-purpose orchestrator; Flink is a specialist engine. That asymmetry — not cost, not difficulty — is what actually decides this fork, and the [Appendix](#a-is-this-the-safest-highest-value-learning-path) makes the case and picks a default.

### Shared: GitHub Actions to AWS via OIDC

Applies to every stage and both Stage 4 branches — the deploy target changes, the credential story doesn't.

**Never put long-lived AWS access keys in GitHub Secrets.** A stored access key never expires, works from anywhere, and is a permanent liability if the repo or a workflow log ever leaks it. OIDC (OpenID Connect) replaces it: GitHub mints a short-lived signed token for each workflow run, AWS verifies it and hands back temporary credentials scoped to one role. Nothing secret is stored anywhere.

1. Register GitHub's OIDC provider once in AWS IAM: `https://token.actions.githubusercontent.com`.
2. Create an IAM **role** (not a user with access keys) whose trust policy — the rule saying *who* is allowed to assume the role — is scoped to this repo: `token.actions.githubusercontent.com:sub = repo:<org>/<repo>:ref:refs/heads/main`, so only workflows on `main` in this repo can assume it.
3. In the workflow, grant `permissions: id-token: write` and call `aws-actions/configure-aws-credentials@v5` with `role-to-assume`.

Full walkthrough: [GitHub Docs — Configuring OpenID Connect in AWS](https://docs.github.com/actions/deployment/security-hardening-your-deployments/configuring-openid-connect-in-amazon-web-services).

### Shared: Infrastructure as Code with OpenTofu

Provision everything above with **[OpenTofu](https://opentofu.org/)** — the SQS queues, EventBridge schedule and Lambda functions of Stage 1; the EC2 instance, security groups and volume of Stage 2; the MSK cluster of Stage 3; the EKS cluster and NAT gateway of Alternative A or the Managed Flink application and its JAR bucket of Alternative B; the ElastiCache cluster from Stage 2 onward; the DynamoDB tables and the S3/CloudFront frontend throughout; and the IAM roles everywhere, including the OIDC trust policy itself. Being able to `destroy` and re-`apply` a whole stage is also what makes Stages 3 and 4 affordable.

OpenTofu is an open-source, CNCF-hosted fork of Terraform: same HCL syntax, same provider ecosystem, so anything you learn transfers either direction. For a greenfield project with no existing Terraform state or modules to migrate, there's no cost to picking it, and it avoids Terraform's more restrictive license entirely.

Beyond the four stages, see [Section 10 (Possible Depth Extensions)](#10-possible-depth-extensions).

---

## 8. Design Questions

### 8.1 Where does the affordability check happen?
The authoritative "can this user afford this?" check must happen inside the engine's keyed state, instead of at order intake. An intake read is stale and lets two rapid buys both pass and oversell the same cash. This choice makes the outcome asynchronous, returning as an Order Result rather than an HTTP response. How does the UI handle that?

That keyed state has to start somewhere: the engine seeds it from the user's DynamoDB `Users` row the first time it sees that `user_id`, then never reads the row again. Which raises its own question — if the engine's state and the `Users` row can disagree, how often do you write the row back, and which one wins after a crash? Note that [Stage 1](#stage-1-sqs--lambda-proof-of-concept) sidesteps this by making the `Users` row itself the keyed state; the question only exists once an engine holds that state separately.

### 8.2 What is the execution price?
A client-supplied `execution_price` is stale by the time the engine sees it, so the fill price has to come from current market state at execution time. But what is "current price"? The latest tick by event-time? What if the relevant tick is late?

### 8.3 Exactly-once vs. at-least-once for orders
If an order can be delivered twice (retries, recovery replays), we need to prevent double-executes and to avoid corrupting the balance. We could use Kafka transactional/exactly-once semantics end to end, or idempotent processing keyed on `order_id`. Do we need both? Why or why not? What are we guaranteeing, and where?

### 8.4 State recovery
When the engine crashes mid-stream, portfolios must recover to a correct state without lost trades and double-applied trades. What is checkpointed, how often, and how do we prove recovery works?

### 8.5 Event-time vs. processing-time and out-of-order ticks
Ticks can arrive out of order. Do we value portfolios on event-time or wall-clock? How late is "too late" for a tick to matter? Come up with a watermark (`max_event_time_seen - t`). Wait up to `t` for late ticks, drop any that arrive later. There are tradeoffs between real-time feel and correctness.

### 8.6 Backpressure
What happens when ticks outpace processing (volatile market, slow sink)? Decide how the engine behaves under load, how you watch Kafka consumer lag, and how the UI degrades — a stale number, a spinner, or a visible warning?

---

## 9. Scope Guardrails

The project does **NOT** have:
- real money, real brokerage integration, or anything regulated.
- a matching engine against other users initially (only single-sided fills against market price). A real order book is an optional stretch goal ([10.2](#10-possible-depth-extensions)), not a requirement.
- multi-asset-class or options/derivatives.

---

## 10. Possible Depth Extensions

1. **End-to-end exactly-once**: no accidental double orders.
2. **A real limit-order book** instead of only instant market orders.
3. **Historical replay / backtesting**: record ticks, then reprocess them to replay a trading session.
4. **Deliberate failure injection**: demonstrate state recovers with no corruption if the engine or a Kafka broker fails mid-stream.
5. **Load testing at multi-user scale**: drive N simulated users and thousands of ticks/sec, measure end-to-end latency with histograms (p50/p95/p99).
6. **Observability**: Prometheus(?) + Grafana(?) dashboards for Kafka consumer lag, engine checkpoint/changelog-restore duration, per-stage latency, backpressure.

---

## 11. Team Structure & Working Agreement (Suggestion)

| Owner | Task |
|---|---|
| Person A | **Ingestion**: Python producer, feed reliability, `market-ticks` schema. |
| Person B | **Engine**: Kafka Streams app, keyed state, joins, watermarks, checkpointing. |
| Person C | **Backend + Frontend**: order intake, Redis pub/sub, websocket fan-out, TypeScript UI + charts. |

---

## Appendix

### A. Is this the safest, highest-value learning path?

A student has a fixed number of hours, and every one spent on infrastructure is an hour not spent on the stateful-join problem this project actually exists to teach — so the [Stage 4 fork](#choosing-between-alternative-a-and-alternative-b) deserves a real answer rather than "it depends." **For most students, Alternative A first is the better bet.** Kubernetes is how an enormous range of teams run software — web services, batch jobs, ML platforms, internal tooling, infrastructure of every description — so hours sunk into it keep returning value whatever specialty you land in. Flink is superb at one thing, and that payoff is contingent on landing in a role that does that thing. Since the two branches bill about the same, attention is the only currency actually at stake here, and the broadly transferable skill is the lower-variance place to spend it.

**The one legitimate reason to invert that: if you are specifically targeting stream-processing or data-engineering roles, go straight to Alternative B.** In that case Kubernetes is the detour, not the destination, and Alternative B puts real Flink — savepoints, watermarks, windowing — on your résumé without a month of manifests in the way. Either branch is defensible; what isn't defensible is climbing to Stage 3, spending ~$550/month, and then not choosing.

Worth saying plainly: the highest-value rungs on this whole ladder are probably Stages 1 and 2, which cost almost nothing and teach the most per hour. Stage 3 exists to make one number visible, and Stage 4 is where you buy a specific skill on purpose. If time runs short, stopping after Stage 2 with a genuinely correct engine beats reaching Stage 4 with a shaky one.

### B. Further Reading

**Streaming & engines**

- [Confluent — Flink vs. Kafka Streams comparison](https://www.confluent.io/blog/apache-flink-apache-kafka-streams-comparison-guideline-users/) — the engine choice in [Section 3](#3-architecture--tech-stack)
- [Amazon Managed Service for Apache Flink — docs](https://docs.aws.amazon.com/managed-flink/latest/java/what-is.html) — Alternative B
- [Amazon Managed Service for Apache Flink — pricing](https://aws.amazon.com/managed-service-apache-flink/pricing/) — KPU-hours, worked examples
- [Coinbase Exchange WebSocket feed](https://docs.cdp.coinbase.com/exchange/websocket-feed/overview) — the market data source

**AWS & deployment**

- [Amazon MSK pricing](https://aws.amazon.com/msk/pricing/) — the Stage 3 number
- [Amazon EKS pricing](https://aws.amazon.com/eks/pricing/) — the Alternative A control-plane charge
- [AWS Lambda pricing](https://aws.amazon.com/lambda/pricing/) — Stage 1
- [Kubernetes documentation](https://kubernetes.io/docs/home/) — for Alternative A
- [OpenTofu](https://opentofu.org/) and its [documentation](https://opentofu.org/docs/) — infrastructure as code
- [GitHub Docs — Configuring OpenID Connect in AWS](https://docs.github.com/actions/deployment/security-hardening-your-deployments/configuring-openid-connect-in-amazon-web-services) — keyless deploys

**API design & testing**

- [OpenAPI Specification](https://spec.openapis.org/oas/latest.html) and [learn.openapis.org](https://learn.openapis.org/) — the spec-driven approach in [Section 6](#6-implementation-phases-roadmap)
- [Testcontainers](https://testcontainers.com/) and the [Java docs](https://java.testcontainers.org/) — the local and CI stack
- [TradingView Lightweight Charts](https://tradingview.github.io/lightweight-charts/) — the frontend charting library
