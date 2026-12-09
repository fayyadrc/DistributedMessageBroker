# Relay Commerce — Product Requirements Document

Dec 9, 2026 · @Fayyad Rahman

## Summary

Relay is a Kafka-inspired message broker written in Go. Relay Commerce is a simulated online store that runs on it, so Relay is proven under realistic load rather than random test messages.

The project has three parts that ship together but stay separate: the Relay broker and its Go client, the Relay Commerce services, and a React monitoring dashboard. Relay never imports commerce code; the store is just one workload it carries.

| Item | Detail |
| --- | --- |
| Project type | Backend infrastructure, distributed systems |
| Language | Go for the broker, client and services; React with TypeScript for the dashboard |
| Architecture | Independent services communicating only through one Relay broker |
| Delivery guarantee | At-least-once, ordered per key, with idempotent consumers |
| Data | Generated customers, products, warehouses and orders; no real gateways or external APIs |
| Main learning goal | How Go handles concurrent workloads: goroutines, channels and shared state under load |

## Project vision

Relay should show how distributed applications communicate reliably without being tightly coupled. The point is not sending messages between two programs. It is understanding the infrastructure that lets large systems run independently, process events asynchronously, recover from failures and scale with demand.

The end state is a small but functional model of a real messaging platform, built in Go to learn the engineering principles behind systems such as Apache Kafka. The build covers eight areas of backend engineering:

| Area | Where Relay exercises it |
| --- | --- |
| Distributed systems | Services run as separate processes over the network; at-least-once delivery, rebalancing and consumer failure |
| Microservice architecture | Five commerce services, each owning its own state and talking only through topics |
| Concurrent programming | A goroutine per connection, a single writer per partition, parallel consumers |
| Event-driven architecture | The whole order lifecycle is driven by events, including compensation when a step fails |
| Message persistence | Segmented append-only log on disk, fsync modes, crash recovery |
| Fault tolerance | Retries with backoff, dead-letter topics, idempotent consumers, broker restart |
| Horizontal scalability | Partitions and consumer groups; more Payment instances added under load |
| Infrastructure monitoring | Broker metrics, consumer lag, message traces and a live React dashboard |

## Problem statement

When an online store wires its services together with direct, synchronous calls, the slowest or least available service sets the pace for every order.

A typical checkout touches inventory, payments, shipping and notifications. If the order service calls each in turn and waits, five problems follow:

- **Tight coupling.** The order service must know every downstream address and API. Adding a new consumer, such as analytics, means changing the producer.
- **Cascading failure.** If notifications are down, checkout fails, or every caller writes its own retry logic.
- **No buffer for spikes.** A flash sale hits every service at once. Requests time out instead of waiting their turn.
- **Lost work.** A crash mid-request loses the in-flight order unless every service persists it first.
- **No shared history.** Nobody can trace what happened to one order, or replay events after fixing a bug.

The learning problem is the same one in miniature. Durability, ordering, delivery guarantees and concurrency are easiest to understand by building a broker and putting realistic load through it.

## How Relay solves it

Relay sits between the services as a durable, append-only log: producers write each event once, and every consumer reads it at its own pace.

| Problem | Relay mechanism |
| --- | --- |
| Tight coupling | Services publish to named topics and subscribe by name. A new consumer group reads existing topics with no change to the producer. |
| Cascading failure | Producers only need the broker to be up. A stopped consumer builds lag and resumes from its last committed offset. |
| No buffer for spikes | The log absorbs bursts. Consumers pull at their own rate, so backlog grows instead of requests failing. |
| Lost work | A message is on disk before the producer gets its ack. Consumers commit offsets only after processing succeeds. |
| Poison messages | A message that keeps failing moves to a retry topic with backoff, then to a dead-letter topic, without blocking its partition. |
| No shared history | Messages stay in the log after consumption until retention expires, so any order can be traced or replayed. |
| One slow step | Add instances to that step's consumer group; partitions are shared out across them. |

## Goals and non-goals

The build delivers a correct, measured single-broker system with a realistic workload on top; clustering waits until that works.

### Goals

1. A working broker in Go with topics, partitions, durable storage, consumer groups, retries and dead-letter topics.
2. Proven correctness: no acknowledged message lost after a broker or consumer crash, and per-key order preserved.
3. A realistic e-commerce workload running through it, built from generated data.
4. Measured throughput, latency, backlog, recovery time and delivery reliability, published as numbers.
5. A React dashboard that shows messages, lag and failures live.

### Non-goals for this build

- Multiple brokers, replication, leader election and Kubernetes (see Future scaling).
- Exactly-once delivery and transactions.
- Compatibility with the Kafka wire protocol or Kafka clients.
- Real payment gateways, warehouse systems, carriers, or email and SMS providers.
- Authentication, TLS and multi-tenancy.

### Go learning objectives

- Structure a concurrent server with goroutines: one per connection, one writer per partition, bounded queues between stages.
- Decide when to share memory behind a lock and when to hand ownership over a channel, using benchmarks to choose.
- Use `context.Context` for cancellation and graceful shutdown across many goroutines.
- Keep the race detector clean and read CPU, block and mutex profiles with pprof.
- Work with the standard networking and I/O packages: `net`, `bufio`, `encoding/binary`, `os` and `net/http`.

## System architecture

One Relay broker sits at the centre. Five commerce services, a load generator and a monitoring stack run as separate processes around it, and the services talk only through Relay.

### Components

| Component | Part | Role | Talks to |
| --- | --- | --- | --- |
| Relay broker | Relay | Stores topics as partitioned logs, serves produce and fetch, coordinates consumer groups | All clients over TCP; Admin API over HTTP |
| Relay Go client (`relay/client`) | Relay | Producer and consumer library: partitioning, batching, group membership, commits, retries | Broker |
| `relayctl` | Relay | CLI for topics, produce, consume, group lag and dead-letter replay | Broker |
| Load generator | Commerce | Simulated customers placing orders from generated data | Order service over HTTP |
| Order service | Commerce | Owns order state: accepts checkouts, confirms, cancels and completes orders | Relay |
| Inventory service | Commerce | Owns stock per warehouse; reserves and releases it | Relay |
| Payment service | Commerce | Simulated card authorisation with a configurable decline rate | Relay |
| Shipping service | Commerce | Creates shipments; simulates dispatch and delivery | Relay |
| Notification service | Commerce | Simulated email and SMS on each status change | Relay |
| Dashboard API | Monitoring | Observer consumer group over every topic; serves traces, store KPIs and broker metrics | Relay; React app |
| React dashboard | Monitoring | Live views of traffic, lag, failures and order journeys | Dashboard API over REST and SSE |

### Architecture rules

- Commerce services import only `relay/client`. They never call each other directly.
- Each service owns its state in its own SQLite file. There is no shared database.
- Relay knows nothing about commerce types. Message values are opaque bytes to the broker.
- Every message carries the standard event envelope, including `trace_id` (see Event model).
- The only synchronous edge is the load generator calling the Order service, as a real storefront would.

### Tech stack

| Layer | Choice |
| --- | --- |
| Broker, client, services | Go, current stable release; standard library for networking and I/O |
| Service state | SQLite through a pure-Go driver, so builds need no C toolchain |
| Dashboard | React, TypeScript, Vite, Recharts; live data over Server-Sent Events |
| Packaging | Docker Compose: one `docker compose up` starts everything |
| Quality and profiling | `go test -race`, Go benchmarks, pprof, `runtime/trace` |

### Repository layout

```
relay/
  cmd/relay-broker/     cmd/relayctl/     cmd/relay-bench/
  internal/{protocol,log,broker,group,metrics}/
  client/                       # the only package commerce imports
commerce/
  datagen/  loadgen/  svc/      # svc = shared consume-process-commit helper
  order/  inventory/  payment/  shipping/  notification/
dashboard/
  api/                          # Go: observer group, REST + SSE
  web/                          # React + TypeScript
deploy/docker-compose.yml
```

One Go module at the repository root, named after the repository: `github.com/<username>/relay-commerce`. Imports then read `relay-commerce/relay/client`, not `relay/relay/client`. Because the broker internals sit under `relay/internal/`, the Go compiler stops `commerce/` and `dashboard/` from importing them, which enforces the rule that commerce imports only `relay/client`.

## Architecture diagram

&#91;embedded content: Relay Commerce architecture · 1 broker, 5 services, monitoring\]

The load generator is the only synchronous caller. Every other component, including the dashboard's observer, reaches the rest only through Relay topics.

## Communication flow

&#91;embedded content: Order lifecycle · success path and two failure branches\]

Each service reacts to the event before it: Inventory to `OrderPlaced`, Payment to `StockReserved`, Order to their results, and Shipping to `OrderConfirmed`. Every event is keyed by `order_id`, so one order's events stay in sequence on each topic. The Notification service and the dashboard's observer read the same events in their own groups without changing the flow.

## Core broker functionality

Relay follows Kafka's model: partitioned append-only logs, pull-based consumers and offset commits, giving at-least-once delivery with order preserved per key. Numbers below are starting defaults, set in config and tuned by measurement.

### Message production

- The client API is `Produce(ctx, topic, key, value, headers)`.
- The partition is `hash(key) mod N` using FNV-1a. Messages with no key go round-robin.
- The client batches per partition and flushes at 16 KB or after 5 ms, whichever comes first.
- The broker acks once the batch is appended. In `fsync=always` mode, the ack waits for the fsync.
- On timeout the client retries up to 3 times. A retry can duplicate a message, so consumers must be idempotent.
- When the client's buffer is full, `Produce` blocks until space frees or the context expires. This pushes backpressure to the producer.

### Topics and partitions

- Topics are created through `relayctl` or the client with a partition count. Auto-create is off by default.
- Each partition is an ordered, append-only sequence. Offsets start at 0 and increase by 1 per message.
- Order is guaranteed only within a partition. Keying by `order_id` keeps one order's events in sequence.
- Relay Commerce uses five business topics with 3 partitions each. Each consumer group also gets three retry topics and one dead-letter topic per business topic it reads (see Retry mechanism).
- Retention is by age (7 days) or size per partition. Whole segments are deleted, never single messages.

### Message storage and queuing

- Each partition is a directory of segment files: `data/orders-0/00000000000000000000.log` plus a matching `.index`.
- A record is `length | crc32 | offset | timestamp | key | value | headers`. The CRC catches torn or corrupt writes.
- A segment rolls over at 64 MB. A sparse index entry every 4 KB maps offset to byte position.
- Three fsync modes: `always` (before ack), `interval` (every 100 ms) and `never` (left to the OS). Each is benchmarked.
- Killing the broker process (`kill -9`) tests crash recovery, not fsync: the OS page cache survives, so even `never` loses nothing. Only losing the machine, its OS or its power shows the difference. To test that, a fault-injection test truncates each segment back to its last fsynced length before restart and checks that every message acked in `always` mode survives.
- On startup the broker scans the active segment, checks CRCs, truncates a torn tail and rebuilds the index if needed.
- Retention and segment rollover must not pull a segment out from under a fetch in progress. Each open segment carries a reference count; retention removes it from the segment list at once but closes and deletes the file only when the count reaches zero.
- Reading does not delete. For each consumer group, the queue is the range from its committed offset to the high-water mark; that range is its lag.

### Message consumption

- Consumers pull with `Fetch(topic, partition, offset, maxBytes, maxWait)`.
- Fetch is a long poll: with no new data, the broker holds the request for up to 500 ms.
- The client runs one goroutine per assigned partition and calls the handler in offset order.
- Each partition has a bounded buffer of 256 messages between fetcher and handler.
- A consumer resumes from its group's committed offset. A brand-new group starts from `earliest` or `latest`, set in config.

### Acknowledgements and delivery guarantees

- There are two acknowledgements. The producer ack says the broker stored the message. The consumer ack is an offset commit after processing.
- Relay uses offset commits, not per-message acks. Committing offset N means everything before N is done.
- Committing only after the handler succeeds gives at-least-once delivery. A crash between processing and commit means redelivery.
- The client commits the highest contiguous processed offset every 1 s or 100 messages, and on shutdown or rebalance.
- Each commit carries the group's generation number. The broker rejects commits from a consumer removed by a rebalance.
- Exactly-once is out of scope. Consumers deduplicate instead (see Idempotent processing).

### Retry mechanism and dead-letter topics

- A transient error is retried in place up to 3 times, with backoff of 100, 200 and 400 ms plus jitter.
- Retry and dead-letter topics belong to one consumer group, named `<group>.<topic>.retry.<delay>` and `<group>.<topic>.dlq`. A shared `<topic>.retry` would be read by every group on that topic, so groups that had already succeeded would process the message again.
- Each delay gets its own topic: `.retry.1s`, `.retry.5s` and `.retry.30s`. A retry consumer waits for the message at the head of its partition, so mixing delays in one topic would hold 1 s retries behind a 30 s one.
- If the in-place retries fail, the client republishes to the group's next retry topic with `attempt + 1` and a `not_before` time, then commits the original offset so the partition moves on.
- A retry consumer waits until `not_before` and re-runs the same handler. After the 30 s tier, further attempts stay on that tier.
- After 5 attempts, or at once for a permanent error such as an invalid payload, the message goes to the group's `.dlq` topic.
- Dead-letter messages carry the error, the failing service and the attempt history in headers.
- `relayctl dlq replay` republishes dead-letter messages to the group's `.retry.1s` topic after a fix, so only the group that failed reprocesses them. Replaying to the original topic would redeliver to every group.
- Trade-off: a retried event can arrive after later events for the same order. Handlers check the order's current state and ignore invalid transitions.

### Consumer groups

- A group is a set of consumers sharing a group ID. Each partition goes to exactly one member, and every group receives every message.
- A coordinator inside the broker handles `JoinGroup`, `SyncGroup`, `Heartbeat` and `LeaveGroup`.
- Members heartbeat every 1 s. A member silent for 6 s is removed.
- A join, leave or timeout triggers a rebalance: the generation number increments, members commit, then receive new partitions.
- The first assignor is range-based. Round-robin can follow.
- With more members than partitions, extra members sit idle. The dashboard shows them.
- Committed offsets are stored per group, topic and partition in an offsets file on disk.

### Backpressure and flow control

- Pull-based consumption means the broker never pushes faster than a consumer can handle.
- Buffers are bounded end to end: the producer buffer, 32 in-flight requests per connection at the broker, and the per-partition fetch buffer.
- A slow consumer shows up as rising lag, not as failures in other services.
- If the disk is full, the broker rejects produce requests with an error code instead of crashing.

### Idempotent processing

- Every message has a unique `id` (a ULID).
- The shared service helper runs one SQLite transaction: check the `processed` table for the `id`, apply the business change, record the `id`, and write any outgoing events to an `outbox` table. Then it commits the offset.
- A separate outbox goroutine in each service publishes `outbox` rows to Relay and deletes each row once the producer ack arrives. A crash between the transaction and the publish leaves the rows in place, so they are sent on restart. Without the outbox, the redelivered message would be skipped as a duplicate and its result event never published, leaving the order stuck.
- The outbox can publish an event twice (crash after the ack, before the delete). The event keeps its `id`, so the downstream `processed` check drops the copy.
- The Order service's HTTP checkout uses the same pattern: the new order and its `OrderPlaced` event are written in one transaction.
- Services add domain guards too: Inventory reserves once per `order_id`, and Payment charges once per `order_id`.

### Wire protocol

- Clients reach the broker over TCP with length-prefixed frames: 4-byte length, 2-byte API key, 2-byte version, 4-byte correlation ID, then the body.
- APIs: `Produce`, `Fetch`, `ListOffsets`, `CommitOffsets`, `FetchOffsets`, `JoinGroup`, `SyncGroup`, `Heartbeat`, `LeaveGroup`, `CreateTopic`, `Metadata`.
- Requests are pipelined on one connection; responses are matched by correlation ID.
- Headers are big-endian binary via `encoding/binary`. Commerce message values are JSON.

### Admin and observability API

- The broker serves HTTP on a separate port: `/metrics` in Prometheus text format, `/api/topics`, `/api/groups` with lag per partition, and `/healthz`.
- `relayctl` covers the same ground from the terminal: create and describe topics, produce, consume, show group lag and replay dead letters.

## Event model

Every message uses one envelope, and every hop in an order's life is one named event on one topic, keyed by `order_id`.

### Envelope

| Field | Type | Example | Purpose |
| --- | --- | --- | --- |
| `id` | ULID string | `01JF8Q2M7K…` | Unique message ID; the deduplication key |
| `topic` | string | `payments` | Where the message was published |
| `key` | string | `ORD-10482` | Picks the partition; keeps one order's events in order |
| `type` | string | `PaymentAuthorised` | Which handler runs |
| `version` | int | `1` | Schema version for later changes |
| `timestamp` | RFC 3339, ms | `2026-12-09T15:04:05.123Z` | Produce time; used for end-to-end latency |
| `attempt` | int | `0` | Retry count |
| `trace_id` | string | `trc_10482` | Links every event of one order for the journey view |
| `causation_id` | ULID string | `id` of the triggering event | Draws the arrows in the journey view |
| `source` | string | `payment-svc` | Publishing service |
| `payload` | JSON object | see below | Business data |

### Event catalogue

| Topic | Event | Producer | Consumer groups |
| --- | --- | --- | --- |
| `orders` | `OrderPlaced` | Order | inventory-svc, notification-svc, observer |
| `orders` | `OrderConfirmed` | Order | shipping-svc, notification-svc, observer |
| `orders` | `OrderCancelled` | Order | notification-svc, observer |
| `orders` | `OrderCompleted` | Order | notification-svc, observer |
| `inventory` | `StockReserved` | Inventory | payment-svc, order-svc, observer |
| `inventory` | `StockUnavailable` | Inventory | order-svc, observer |
| `inventory` | `StockReleased` | Inventory | order-svc, observer |
| `payments` | `PaymentAuthorised` | Payment | order-svc, observer |
| `payments` | `PaymentFailed` | Payment | inventory-svc, observer |
| `shipments` | `ShipmentCreated` | Shipping | observer |
| `shipments` | `ShipmentDispatched` | Shipping | order-svc, notification-svc, observer |
| `shipments` | `ShipmentDelivered` | Shipping | order-svc, notification-svc, observer |
| `notifications` | `NotificationSent` | Notification | observer |

A group receives every event on a topic it subscribes to. Handlers skip types they don't need and still commit the offset.

### Example message

```json
{
  "id": "01JF8Q2M7KX3T9V4B6N1C5D8EA",
  "topic": "orders",
  "key": "ORD-10482",
  "type": "OrderPlaced",
  "version": 1,
  "timestamp": "2026-12-09T15:04:05.123Z",
  "attempt": 0,
  "trace_id": "trc_10482",
  "causation_id": null,
  "source": "order-svc",
  "payload": {
    "order_id": "ORD-10482",
    "customer_id": "CUS-0417",
    "emirate": "Dubai",
    "lines": [
      { "sku": "SKU-0042", "qty": 2, "unit_price_aed": 129.00 },
      { "sku": "SKU-0187", "qty": 1, "unit_price_aed": 349.00 }
    ],
    "subtotal_aed": 607.00,
    "vat_aed": 30.35,
    "total_aed": 637.35
  }
}
```

## E-commerce simulation: Relay Commerce

Relay Commerce is a fictional UAE online retailer whose customers, products, warehouses, payments and deliveries are all generated, so every run is realistic, repeatable and free. It replaces random test messages with the event traffic of a real store.

### Domain model

| Entity | Key fields | Generated volume |
| --- | --- | --- |
| Customer | id, name, email, emirate, preferred channel | 1,000 |
| Product | sku, name, category, price in AED, weight | 200 across 8 categories |
| Warehouse | id, city, stock per SKU | 3: Dubai, Abu Dhabi, Sharjah |
| Order | id, customer, lines, subtotal, 5% VAT, total, status | 10,000 in a standard run |
| Payment | id, order, amount, method, result | One per reserved order |
| Shipment | id, order, warehouse, carrier, ETA, status | One per confirmed order |
| Notification | id, customer, channel, template | One per status change |

### Data generator

- `commerce/datagen` writes the catalogue, customers and starting stock as JSON fixtures that services load at start.
- A `--seed` flag makes every run repeatable, so a scenario can be replayed exactly.
- Orders arrive as a Poisson process at a set rate. Flash-sale mode ramps the rate in steps.
- Baskets hold 1 to 4 lines. Product popularity is skewed, so bestsellers sell out and trigger real stock-outs.
- Concurrent-customer mode runs N goroutines, each acting as one shopper: 100, 500 or 1,000 at once.

### Business rules

- Order states: `PLACED` → `RESERVED` → `CONFIRMED` → `DISPATCHED` → `COMPLETED`, or `CANCELLED` from `PLACED` or `RESERVED`.
- Inventory picks the warehouse nearest the customer's emirate that holds every line. If none does, it publishes `StockUnavailable`; there are no split shipments.
- Stock is reserved before payment, so customers are never charged for items that can't ship.
- A `PaymentFailed` releases the reservation. The Order service cancels only after `StockReleased`, so a cancelled order never holds stock.
- Payment declines 3% of attempts and takes 20 to 200 ms. Both are configurable.
- Prices are in AED, with 5% VAT added to the subtotal.
- Shipping picks a carrier by parcel weight, then dispatches and delivers after simulated delays. A time-scale flag compresses days into seconds for demos.
- Notifications go out on every customer-facing status change and are written to a log and SQLite, not sent.

### Services

| Service | Consumes | Produces | Owns | Instances |
| --- | --- | --- | --- | --- |
| Order | `inventory`, `payments`, `shipments` | `orders` | Orders and their status | 1 |
| Inventory | `orders`, `payments` | `inventory` | Stock and reservations per warehouse | 1 |
| Payment | `inventory` | `payments` | Payment attempts | 1 to 3, one group |
| Shipping | `orders` | `shipments` | Shipments | 1 to 2 |
| Notification | `orders`, `shipments` | `notifications` | Sent-message log | 1 to 2 |

Inventory stays at one instance because stock is shared across all orders; two instances would each hold their own copy. Scaling it is listed under Future scaling.

Every service is built on the shared `commerce/svc` helper: consume, deduplicate, run the handler, write results to the outbox in the same transaction, commit, and publish from the outbox. A new service is mostly one handler function.

### Chaos and control

Each service exposes a small HTTP control port, so scenarios can be run from a script or the dashboard:

- `/control/slow?ms=50` adds delay to every message.
- `/control/fail?rate=0.01` makes a share of messages fail.
- `/control/crash` exits the process mid-stream.
- `/healthz` reports liveness.
- The load generator adds `/control/rate?orders_per_sec=200` and start and stop.

### Demo scenarios

| Scenario | What happens | What Relay shows |
| --- | --- | --- |
| A. Normal trading | 20 orders per second for 5 minutes | Steady throughput, low lag, orders reaching `COMPLETED` |
| B. Flash sale | Rate ramps from 20 to 500 orders per second for 60 seconds | Backlog grows then drains; bestsellers sell out and orders cancel cleanly |
| C. Notification outage | Notification service stopped for 2 minutes | Its lag climbs, checkout is unaffected, and it catches up with nothing lost |
| D. Payment glitch | 1 in 500 payment events is malformed | Retries, then the dead-letter topic; other orders keep flowing; replay after the fix |
| E. Broker crash | Broker killed with `kill -9` during a flash sale | Restart, services reconnect, no acknowledged order lost |
| F. Scale out | Payment goes from 1 to 3 instances under load | Rebalance spreads partitions and throughput rises |

## Go concurrency model

Every independent flow of work gets its own goroutine, and every piece of shared state has a single owner, so data races are avoided by design rather than by luck.

| Where | Pattern | Why |
| --- | --- | --- |
| Connections | One goroutine reads frames per TCP connection; a second writes responses | Pipelined requests without blocking reads |
| Partition log | One writer goroutine per partition, fed by a channel of append requests; readers load the high-water mark with `sync/atomic` | No lock on the write path; ordering by construction |
| Long-poll fetch | Waiters block on a per-partition notify channel that is closed and replaced on each append | A fetch returns as soon as data lands |
| Group coordinator | One goroutine owns all group state; requests arrive on a channel (actor pattern) | Rebalance logic without locks |
| Client consumer | One goroutine per assigned partition, with a bounded channel to the handler | Parallel across partitions, ordered within one |
| Client producer | A batch per partition, flushed by a ticker goroutine or when full | Fewer, larger writes for throughput |
| Shutdown | `context.Context` cancellation with `errgroup`: stop fetching, drain, commit, close | Graceful stop with no lost commits |
| Metrics | Atomic counters and per-partition latency histograms | Counting on the hot path stays cheap |

Three concurrency experiments are part of the build, each measured:

1. The partition log guarded by a `sync.Mutex` versus owned by a single writer goroutine.
2. Throughput as `GOMAXPROCS` goes from 1 to 2, 4 and 8.
3. Producer batch size against end-to-end latency.

Every test runs under `go test -race`. CPU, goroutine, block and mutex profiles come from pprof, and `runtime/trace` shows scheduling under load.

## Monitoring dashboard

The React dashboard shows Relay working while the store runs: traffic, lag, failures and the full journey of any order, updated live.

### Data path

- The broker's Admin API supplies topic, partition and consumer-group metrics.
- The Dashboard API is a Go service in its own `observer` consumer group across every topic, including retry and dead-letter topics. Observability is just another consumer.
- It keeps the latest 50,000 messages in memory, indexed by `order_id` and `trace_id`, and computes store KPIs from the events.
- The React app loads snapshots over REST and receives live updates over Server-Sent Events.

### Views

| View | Shows | Demonstrates |
| --- | --- | --- |
| Overview | Messages in and out per second, end-to-end latency p50, p95 and p99, total lag, retry and dead-letter counts | Throughput, latency, backlog |
| Topics | Partitions, high-water marks, size on disk, rate per partition | Storage and partitioning |
| Consumer groups | Members, partition assignment, committed offset and lag per partition, rebalance history | Consumer groups, backpressure |
| Message stream | Live tail, filtered by topic, event type or key | Production and consumption |
| Failures | Retry queues, dead-letter entries with error and attempts, a replay button | Retries and dead-letter handling |
| Order journey | Every event for one order: service, topic, partition, offset, timestamps and latency per hop | End-to-end flow through `trace_id` |
| Store | Orders per minute, revenue in AED, status funnel, stock per warehouse | The business running on Relay |
| Scenarios | Run scenarios A to F, change the order rate, slow or crash a service | Failure handling, live |

The broker restart in scenario E runs from the scenario script, because the dashboard depends on the broker it would be restarting.

## Build phases

The build runs in six phases, each ending in a gate that can be demonstrated; a phase is done only when its gate passes.

| Phase | Build | Exit gate |
| --- | --- | --- |
| 1. Core message broker | TCP protocol; topics with N partitions (run with 1); produce and fetch on an in-memory log; Go client; `relayctl`; skeleton services that publish and consume a test event. A group here is only a name with in-memory committed offsets and one member; the coordinator, heartbeats and rebalancing come in phase 3 | A CLI producer sends 1,000 messages and two consumer groups each receive all of them, in order |
| 2. Reliability | Segmented disk log with index and CRC; fsync modes; persisted committed offsets; crash recovery; commit after processing; per-group retry topics with backoff; dead-letter topics and replay; idempotency and outbox helper | `kill -9` during 10,000 messages, restart: zero lost and zero reordered per key. The simulated power-loss test passes in `fsync=always` mode. A poison message reaches the dead-letter topic while others flow |
| 3. Concurrency and performance | Multiple partitions; group coordinator with heartbeats and rebalancing; one goroutine per partition in the client; produce and fetch batching; long-poll fetch; bounded buffers; `relay-bench`; pprof | Throughput measured with 1, 2 and 3 consumers on 3 partitions; `go test -race` clean |
| 4. Distributed architecture | Relay Commerce: data generator, load generator, five services as separate processes in Docker Compose, HTTP order endpoint, compensation flow, per-service SQLite, chaos controls | A seeded order goes from `OrderPlaced` to `OrderCompleted`. Stopping Notification builds lag that drains on restart |
| 5. Monitoring and demonstrations | Broker Admin API, Dashboard API, React views, order journey inspector, scenario panel and scripts | Clicking an order shows its full timeline; scenarios A to F each run from one command or button |
| 6. Testing and performance evaluation | Full experiment matrix, invariant checker, benchmark report with charts, README and architecture write-up including the scaling path | Every experiment has measured numbers in the report; one `docker compose up` starts everything |

In phase 4, “distributed” means the store runs as independent processes over the network around one broker. A multi-broker Relay cluster is not in these phases; it is described under Future scaling.

Testing is not saved for phase 6. Unit and integration tests land with each feature, and the race detector runs from phase 1.

## Testing and performance evaluation

Every claim Relay makes is backed by a test or a measured run. Performance is measured, never assumed, and results go into a separate benchmark report.

### Test layers

- **Unit:** record encoding, CRC checks, index lookup, partitioner, assignor, retry backoff.
- **Integration:** broker and client in one test process, with the broker killed and restarted mid-stream.
- **Property-based:** random sequences of produce, consume, crash and restart, checked for loss and reordering.
- **Race detection:** `go test -race` on every run.
- **End to end:** the Compose stack runs each scenario, then the invariant checker runs.

### Invariant checker

After each run, a checker compares what was produced with what each group processed. It reports four counts: lost, duplicated, out of order per key, and dead-lettered. It also checks the store's own rules:

- Stock never goes negative.
- No order is charged twice.
- Every order ends `COMPLETED` or `CANCELLED`.
- Every cancelled order's stock is released.

### Experiments

| # | Experiment | Setup | Demonstrates | Passes when |
| --- | --- | --- | --- | --- |
| 1 | 1,000 messages | 1 producer, 1 consumer, 1 partition | Basic functionality | All 1,000 consumed in order; 0 lost |
| 2 | 10,000 messages | 1 producer, 1 group, 3 partitions | Increased workload | 0 lost; throughput and latency recorded |
| 3 | 100,000 messages | Batched producer, 3 consumers | Higher-volume processing | 0 lost; throughput, p99 latency and peak lag recorded |
| 4 | Multiple consumers | 1, 2, 3 and 6 consumers on 3 and 6 partitions | Concurrent processing | Throughput curve recorded; extra consumers beyond the partition count shown idle |
| 5 | Consumer shutdown | Kill one consumer mid-run | Failure handling | Rebalance within the 6 s session timeout; 0 lost |
| 6 | Broker restart | `kill -9` the broker mid-run, then restart; repeat with simulated power loss (segments truncated to their last fsync) | Crash recovery and message persistence | 0 acknowledged messages lost after `kill -9` in every fsync mode, and after simulated power loss in `always` mode; messages lost in `interval` and `never` modes recorded; recovery time recorded |
| 7 | Slow consumer | Handler sleeps 50 ms per message | Backpressure and queue buildup | Lag grows while other groups are unaffected; lag drains once the delay is removed |
| 8 | Duplicate delivery | Crash after processing, before commit | Idempotent processing | Redeliveries detected and skipped; 0 double effects |

Each experiment runs 3 to 5 times. The report gives the median and the spread, plus the machine, Go version, fsync mode, message size and partition count.

### Performance metrics

| Metric | Definition | How it is measured |
| --- | --- | --- |
| Throughput | Messages per second produced and consumed | Broker counters over 1 s windows; `relay-bench` totals divided by duration |
| Latency | Time from produce until the consumer's handler succeeds | Envelope timestamp against handler completion, in a latency histogram; reported as p50, p95, p99. Measured at the handler, not the commit, because commits are batched every 1 s or 100 messages and would add up to 1 s |
| Commit delay | Time from handler completion to offset commit | Separate histogram; shows the redelivery window after a crash |
| Backlog | High-water mark minus committed offset, per group and partition | Admin API, sampled every second |
| Recovery time | From a failure until lag returns to its level before the failure | Failure timestamp from the scenario script against the lag series |
| Delivery reliability | Counts of lost, duplicated and out-of-order messages | Invariant checker, comparing produced and processed message IDs |

Benchmarks vary one setting at a time: fsync mode, partition count, producer batch size, message size (256 B, 1 KB, 10 KB) and consumer count.

## Success criteria

Relay is done when a simulated store processes orders end to end while Relay visibly manages every message between its services, and each item below has evidence.

- [ ] Independent services communicate through one central broker.

  Evidence: five services and the broker run in Compose, and no service calls another in code.
- [ ] Producers publish messages to different topics.

  Evidence: the Topics view shows traffic on all five business topics.
- [ ] Consumers subscribe to the topics relevant to them.

  Evidence: the event catalogue matches each group's subscriptions on the Consumer groups view.
- [ ] Multiple consumers process messages concurrently.

  Evidence: experiment 4 and scenario F.
- [ ] Messages are stored persistently.

  Evidence: experiment 6 shows 0 acknowledged messages lost after `kill -9`, and after simulated power loss in `fsync=always` mode.
- [ ] Acknowledgements and message retries work.

  Evidence: offset commits after processing; scenario D moves a poison message through retries to the dead-letter topic.
- [ ] The system recovers from consumer and broker failures.

  Evidence: experiments 5 and 6 and scenarios C and E, with recovery times recorded.
- [ ] Consumer groups distribute the workload.

  Evidence: partition assignment changes on the dashboard as Payment scales from 1 to 3 instances.
- [ ] Performance is benchmarked under different workloads.

  Evidence: the benchmark report covers experiments 1 to 8 with measured numbers.
- [ ] A documented architecture explains how the system could scale.

  Evidence: the README and architecture write-up, including the Future scaling path.

## Future scaling (aspirational, not planned)

None of this is in the build plan. It records how Relay could grow toward real-world infrastructure, so the architecture write-up can explain the path, and it starts only after phase 6 is complete.

| Step | What it adds | Main problem to solve |
| --- | --- | --- |
| Multiple brokers | Partitions spread across several broker nodes | Metadata: which broker leads which partition, and how clients find it |
| Replication | A leader and followers per partition, with an in-sync replica set | Acks that wait for replicas; deciding which replicas are caught up |
| Controller and leader election | A Raft-based controller, for example built on the `hashicorp/raft` library | Failover without split brain |
| Scaling Inventory | Stock partitioned by SKU, or moved to a shared database | Today stock has a single writer |
| Exactly-once | Producer IDs with sequence numbers, then transactions | Duplicates from producer retries |
| Security | TLS, client authentication and per-topic access control | Running beyond a trusted local network |
| Kubernetes | Brokers as StatefulSets with persistent volumes | Storage that follows a broker across restarts |
| Tiered storage | Old segments moved to object storage | Cost of long retention |

## Risks, open questions and glossary

The biggest risk is scope: twelve components is a lot for one builder, so every phase ends at a working, demonstrable gate.

### Risks

| Risk | Impact | Mitigation |
| --- | --- | --- |
| Scope creep | Phases slip and nothing is finished | Demonstrable gate per phase; thin services on one shared helper |
| Concurrency bugs | Lost or reordered messages | Single-owner goroutines; `-race` on every run; property tests with random crashes |
| fsync cost hidden | Throughput looks good while durability is weak | Benchmark every fsync mode and state which mode each number uses; test durability with simulated power loss, since `kill -9` cannot show it |
| Retries reorder events | An order lands in the wrong state | State-machine guards; invalid transitions logged and counted |
| Noisy laptop benchmarks | Misleading numbers | Repeated runs, medians with spread, background load kept low |

### Open questions

- [ ] Keep JSON for commerce payloads, or move to a binary format such as Protobuf for the benchmarks?
- [ ] One fixed simulated time scale for shipping, or one per scenario?

### Decided

- [x] Committed offsets go in a file per group. An internal offsets topic, as Kafka uses, needs log compaction and brings little benefit with one broker.
- [x] The first partition assignor is range-based; round-robin can follow.
- [x] A payment failure sends one notification, on `OrderCancelled`. Notification does not consume `PaymentFailed`, so the customer gets one message per order status change.

### Glossary

| Term | Meaning |
| --- | --- |
| Topic | A named stream of messages, such as `orders` |
| Partition | One ordered, append-only log within a topic |
| Offset | A message's position within its partition |
| High-water mark | The offset after the last stored message in a partition |
| Consumer group | Consumers sharing the work of a topic; each group gets every message |
| Commit | A consumer recording the offset it has finished processing |
| Lag | High-water mark minus committed offset: messages waiting for a group |
| Rebalance | Reassigning partitions when group members join or leave |
| Dead-letter topic | Where messages go after exhausting retries |
| Idempotent | Safe to process twice with the same result as once |
| Backpressure | Slowing producers or building lag instead of overloading consumers |
