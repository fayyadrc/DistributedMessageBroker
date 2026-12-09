# Relay Commerce

Relay is a message broker I'm writing in Go to learn how Kafka-style systems work. It stores each topic as partitioned append-only logs on disk, and consumers pull messages and commit offsets. Delivery is at least once, and messages with the same key stay in order.

Relay Commerce is a made-up UAE online shop that runs on top of it. Five services (order, inventory, payment, shipping, notification) only talk to each other through Relay, so the broker gets tested with real order traffic, stock-outs and failed payments instead of random strings.

It runs on a single broker. Replication, clustering and exactly-once delivery are out of scope for now.

