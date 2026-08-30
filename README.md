# Real-Time Paper Trading & Portfolio Valuation

## 1. Overview

A paper-trading app that streams live prices, lets users simulate trades, and updates portfolio value in real time.

**The technical challenge is maintaining state across two independent event streams that arrive continuously and out of order.** Specifically:

- Joining a **market-tick stream** and a **user-order stream** on shared keyed state.
- Deciding **event-time vs. processing-time** semantics and handling late/out-of-order ticks with watermarks.
- Guaranteeing **exactly-once** processing so a replayed order doesn't double-spend a user's cash.
- **Checkpointing and recovering** engine state so a crash doesn't lose or corrupt portfolios.
- Handling **backpressure** when ticks arrive faster than we can process them.
- Locating the **authoritative "can this user afford this?" check** correctly in a distributed system where the truth lives in the stream processor (Flink) instead of the web backend.

The goal is to learn distributed stream processing and build a correct, fault-tolerant, stateful stream join with real consistency guarantees.

---

## 2. Core Features

1. **Live Market Ingestion** — Stream real-time ticker data from a free provider into Kafka.
2. **Interactive Charting UI** — Render live price movement in the browser with a professional charting library.
3. **Simulated Order Execution** — Provision each user with virtual cash (e.g., $100,000) and process market Buy/Sell orders.
4. **Real-Time Portfolio Valuation** — Continuously join the live tick stream against each user's position state and recompute total portfolio value on every relevant price change.

The engineering difficulty is in Section 7 (Design Questions) and Section 9 (Possible Depth Extensions).

---

## 3. Architecture & Tech Stack

| Layer | Choice | Notes |
|---|---|---|
| Message Broker | **Apache Kafka** | KRaft mode (no Zookeeper) via Docker Compose for local dev. |
| Stream Processing | **Apache Flink** (DataStream API) | Stateful keyed joins, watermarking, checkpointing. |
| State / Fast Reads | **Redis** | Holds latest computed portfolio values for fast frontend reads. |
| Ingestion (Producer) | **Python** | Connects to a free websocket feed, publishes JSON to Kafka. |
| Backend / Fan-out | **WebSocket server** (language TBD) | Subscribes to Redis, pushes updates to the browser; accepts order submissions. |
| Frontend | TypeScript(?) + **TradingView Lightweight Charts** | Free, open-source, canvas-based charts. |

### Data source decision: Crypto vs Equities
- **Real-time equity data** is paywalled, limited, and heavily rate-limited.
- **Equity markets close** making development/test difficult during evenings and weekends. 
- **Crypto** websockets from major exchanges **(Coinbase [public feed](https://docs.cdp.coinbase.com/exchange/websocket-feed/overview))** are free and run 24/7.

**Decision**: crypto for 24/7 availability

---

## 4. System Architecture Flow

```mermaid
%%{init: {"theme": "dark"}}%%
graph TD
    Market["Free Market Feed<br>Crypto / delayed equities"]
    Ingest["Python Producer"]
    KTicks("Kafka Topic:<br>market-ticks")
    KOrders("Kafka Topic:<br>user-orders")
    Flink{{"Apache Flink<br>Stateful PnL Engine"}}
    State[("Redis<br>Latest Valuations")]
    Backend["WebSocket Server<br>+ Order Intake"]
    UI["TypeScript Frontend<br>TradingView Charts"]

    Market -->|WebSocket| Ingest
    Ingest -->|Publish JSON| KTicks
    UI -->|Submit order HTTP POST| Backend
    Backend -->|Publish order| KOrders
    KTicks --> Flink
    KOrders --> Flink
    Flink -->|Authoritative execution + PnL| State
    Flink -.->|Rejected order / fill confirmation| Backend
    State -->|Pub/Sub| Backend
    Backend -->|WebSocket push| UI
```

**Note:** Flink is the single source of truth for cash, holdings, and whether a trade can execute.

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
- no `execution_price` because it is decided by the engine against current market state at the moment of execution (Section 7).
- `quantity` are in each asset's base units (e.g. satoshis for BTC, 100000000 = 1 BTC)

### C. Portfolio State Update: Flink → Redis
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

### D. Order Result: Flink → Backend (new)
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

---

## 6. Implementation Phases (Roadmap)

### Phase 1: The Data Pipeline (Ingestion)
- [ ] Kafka in KRaft mode via `docker-compose.yml`.
- [ ] Python producer connecting to the chosen free feed.
- [ ] Publish normalized ticks to `market-ticks`. Handle reconnects and gaps in the source feed gracefully.
- [ ] **Completion criteria:** ticks flowing into Kafka continuously; producer survives a dropped upstream connection.

### Phase 2: Flink Stream Processing (The Engine)
- [ ] Flink project consuming `market-ticks`.
- [ ] Keyed state per user (start with a hardcoded mock user).
- [ ] Compute `(shares × latest price) + cash` on each relevant tick and sink to a Redis hash.
- [ ] Introduce event-time + watermarks
- [ ] **Completion criteria:** a mock portfolio's value updates live in Redis as prices move.

### Phase 3: The Frontend
- [ ] TypeScript app with `lightweight-charts`.
- [ ] Render live candlestick/line data streamed via websocket.
- [ ] Display the mock portfolio value updating in real time.
- [ ] **Completion criteria:** a human can watch a chart move and a portfolio number move with it.

### Phase 4: Order Execution
- [ ] Buy/Sell UI → HTTP POST to backend → publish to `user-orders` (backend does *not* validate affordability).
- [ ] Flink consumes `user-orders`, joins against per-user keyed state, decides execution, adjusts cash + holdings, emits an Order Result.
- [ ] Frontend reflects fills and rejections.
- [ ] **Completion criteria:** a user can trade, get correctly filled or rejected, and see PnL update — end to end.

Beyond Phase 4 look in Section 9

---

## 7. Design Questions

### 7.1 Where does the affordability check happen?
The authoritative "can this user afford this?" check must happen inside Flink's keyed state, instead of at order intake. An intake read is stale and lets two rapid buys both pass and oversell the same cash. This choice makes the outcome asynchronous, returning as an Order Result rather than an HTTP response. How does the UI handle that?

### 7.2 What is the execution price?
Client-supplied `execution_price` is stale. We need to fill price from current market state at execution time. What is "current price"? The latest tick by event-time? What if the relevant tick is late?

### 7.3 Exactly-once vs. at-least-once for orders
If an order can be delivered twice (retries, recovery replays), we need to prevent double-executes and to avoid corrupting the balance. We could use Kafka transactional/exactly-once semantics end to end, or idempotent processing keyed on `order_id`. Do we need both? Why or why not? What are we guaranteeing, and where?

### 7.4 State recovery
When the Flink job crashes mid-stream, portfolios must recover to a correct state without lost trades and double-applied trades. What is checkpointed, how often, and how do we prove recovery works?

### 7.5 Event-time vs. processing-time and out-of-order ticks
Ticks can arrive out of order. Do we value portfolios on event-time or wall-clock? How late is "too late" for a tick to matter? Come up with watermark (max_event_time_seen - t, t is seconds/ms). Wait up to t time for late ticks, drop any ticks past time t. There are tradeoffs between real-time feel and correctness.

### 7.6 Backpressure
What happens when ticks outpace processing (volatile market, slow sink)? Flink's backpressure behavior, Kafka consumer lag, and how the UI degrades need to be addressed.

---

## 8. Scope Guardrails

The project does **NOT** have:
- real money, real brokerage integration, or anything regulated.
- a matching engine against other users initially (only single-sided fills against market price). A real order book is an optional stretch goal (9.2), not a requirement.
- multi-asset-class or options/derivatives.

---

## 9. Possible Depth Extensions

1. **End-to-end exactly-once**: no accidental double orders.
2. **A real limit-order book** instead of only instant market orders.
3. **Historical replay / backtesting**: record ticks, then reprocess them to replay a trading session.
4. **Deliberate failure injection**: demonstrate state recovers from a checkpoint with no corruption if Flink job mid-stream for a Kafka broker fails mid-stream. 
5. **Load testing at multi-user scale**: drive N simulated users and thousands of ticks/sec, measure end-to-end latency with histograms (p50/p95/p99).
6. **Observability**: Prometheus(?) + Grafana(?) dashboards for Kafka consumer lag, Flink checkpoint duration, per-stage latency, backpressure.
---

## 10. Team Structure & Working Agreement (Suggestion)

| Owner | Task |
|---|---|
| Person A | **Ingestion**: Python producer, feed reliability, `market-ticks` schema. |
| Person B | **Engine**: Flink job, keyed state, joins, watermarks, checkpointing. |
| Person C | **Backend + Frontend**: order intake, Redis pub/sub, websocket fan-out, TypeScript UI + charts. |

---
