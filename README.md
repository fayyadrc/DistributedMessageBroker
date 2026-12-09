# Relay Commerce

Relay is a message broker I'm writing in Go to learn how Kafka-style systems work. It stores each topic as partitioned append-only logs on disk, and consumers pull messages and commit offsets. Delivery is at least once, and messages with the same key stay in order.

Relay Commerce is a made-up UAE online shop that runs on top of it. Five services (order, inventory, payment, shipping, notification) only talk to each other through Relay, so the broker gets tested with real order traffic, stock-outs and failed payments instead of random strings.

It runs on a single broker. Replication, clustering and exactly-once delivery are out of scope for now.

## Status

Just started. The broker binary starts, listens on a port and shuts down cleanly on Ctrl-C, and that's it so far. The build is split into six phases, from an in-memory broker up to a benchmark report, and each phase has to pass a test before the next one starts.

## Running it

You need Go 1.27.

```bash
make run     # start the broker on :9092
make check   # go vet, staticcheck, then tests with the race detector
```

## Design

The full design is in the [PRD](<Relay Commerce — Product Requirements Document.md>). It covers the wire protocol, the storage format, consumer groups, retries and dead-letter topics, the order flow, the React dashboard and the experiments I plan to run.
