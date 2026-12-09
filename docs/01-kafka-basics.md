# Kafka basics — learn through this project

## When should Kafka be used?

Use Kafka when one service publishes events that one or more other services need to process asynchronously and independently. Common examples include order events, payment events, audit streams, telemetry and data ingestion.

Do not add Kafka automatically to every application. A normal HTTP request is often simpler for immediate request/response operations and small CRUD systems.

## Important vocabulary

- **Event:** A fact that something happened, e.g. `OrderCreated`.
- **Producer:** An application that publishes events.
- **Broker:** A Kafka server that stores and serves event records.
- **Topic:** A named stream, e.g. `orders.created`.
- **Partition:** An ordered append-only part of a topic. Ordering is guaranteed within a partition, not across all partitions.
- **Message key:** Helps choose a partition. This project uses the OrderId as key.
- **Consumer:** An application that reads events.
- **Consumer group:** Consumer instances coordinate to read topic partitions. A partition is assigned to one consumer in a group at a time.
- **Offset:** A record position within a partition.
- **Rebalance:** Kafka redistributes partition assignments when group membership changes.

## Follow the code

1. `OrderApi/Program.cs` receives the HTTP request.
2. `OrderEventProducer.cs` serializes and publishes the event.
3. Kafka stores it in `orders.created`.
4. `OrderCreatedConsumer.cs` subscribes and processes the record.
5. The consumer commits the offset after demo processing.

## Delivery and reliability

With manual commits after processing, a crash between business work and offset commit can cause a record to be delivered again. Production consumers should be idempotent.

Producer idempotence reduces duplicates from producer retries within Kafka's producer guarantees. It does not make the whole business workflow exactly-once.

## Exercises

1. Change the topic name in both appsettings files.
2. Publish five orders and inspect the consumer logs.
3. Run two consumer instances with the same group ID and explore partition assignments.
4. Change the group ID and observe the new group reading from the earliest available offset.
5. Add an `orders.cancelled` topic.
6. Add SQL Server persistence and implement the transactional outbox pattern.

## Production next steps

- Transactional Outbox to persist business state and event intent atomically.
- Idempotency using EventId or a business key.
- Bounded retries and a dead-letter topic.
- Event contract versioning/schema compatibility.
- TLS, SASL, ACLs, secrets, metrics, tracing and monitoring.
- Replication factor and partition count chosen for the deployment.
