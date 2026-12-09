# Apache Kafka with .NET 8 — Order Events Demo

A beginner-friendly runnable project demonstrating event-driven communication with Apache Kafka and .NET 8.

## What you will build

- **OrderApi** — ASP.NET Core API that accepts an order and publishes an `OrderCreated` event.
- **OrderConsumer** — .NET Worker Service that consumes events from Kafka.
- **Kafka** — local broker started by Docker Compose (KRaft mode, no ZooKeeper).
- **Kafka UI** — browser interface to inspect topics and messages.

> This is an educational starter. The order store is in-memory and this is not production-ready. The README explains the production patterns to add next.

## Architecture

```text
HTTP client -> OrderApi (.NET 8)
                  |
                  | publish OrderCreated
                  v
             Kafka broker
             topic: orders.created
                  |
                  v
          OrderConsumer (.NET 8 Worker)
                  |
                  v
          Simulated downstream work
```

Kafka is useful when a service needs to publish events that multiple other services can process asynchronously and independently. For simple CRUD or immediate request/response operations, a normal API call is often simpler.

## Prerequisites

- .NET 8 SDK
- Docker Desktop with Docker Compose v2

```bash
dotnet --version
docker --version
docker compose version
```

## 1. Start Kafka

From the repository root:

```bash
docker compose up -d
docker compose ps
```

Kafka is available to host-run .NET applications at `localhost:9092`. Kafka UI: http://localhost:8080.

## 2. Start the consumer

In terminal 1:

```bash
dotnet run --project src/OrderConsumer
```

## 3. Start the API

In terminal 2:

```bash
dotnet run --project src/OrderApi --urls http://localhost:5000
```

Swagger is available at http://localhost:5000/swagger in Development.

## 4. Create an order

Use Swagger or run:

```bash
curl -X POST http://localhost:5000/api/orders \
  -H "Content-Type: application/json" \
  -d '{"customerName":"Rahul","amount":5000}'
```

The API returns HTTP 202 after publishing the event. Check the consumer terminal for the received event. Kafka UI can also be used to inspect the `orders.created` topic.

## Kafka concepts in this project

| Concept | Code / value |
|---|---|
| Producer | `src/OrderApi/Kafka/OrderEventProducer.cs` |
| Consumer | `src/OrderConsumer/Workers/OrderCreatedConsumer.cs` |
| Broker | Kafka container in `docker-compose.yml` |
| Topic | `orders.created` |
| Event contract | `src/Shared/Events/OrderCreated.cs` |
| Consumer group | `order-created-workers` |

A topic is a named stream of events. A producer writes messages. A consumer reads them. A consumer group allows multiple instances to share topic partitions.

## Configuration

Applications read settings from appsettings.json. You can override them with environment variables:

- `Kafka__BootstrapServers` (default: `localhost:9092`)
- `Kafka__Topic` (default: `orders.created`)
- `Kafka__GroupId` (consumer only; default: `order-created-workers`)

For applications running inside the Compose network, use `kafka:29092`, not `localhost:9092`.

## Project structure

```text
apachekafkaproject/
├── docker-compose.yml
├── .gitignore
├── README.md
├── docs/
│   ├── 01-kafka-basics.md
│   └── 02-local-commands.md
└── src/
    ├── Shared/
    │   ├── Shared.csproj
    │   └── Events/OrderCreated.cs
    ├── OrderApi/
    │   ├── OrderApi.csproj
    │   ├── Program.cs
    │   ├── appsettings.json
    │   └── Kafka/
    │       ├── KafkaOptions.cs
    │       └── OrderEventProducer.cs
    └── OrderConsumer/
        ├── OrderConsumer.csproj
        ├── Program.cs
        ├── appsettings.json
        └── Workers/
            ├── KafkaConsumerOptions.cs
            └── OrderCreatedConsumer.cs
```

## Troubleshooting

- If apps cannot connect, make sure Docker Desktop is running and Kafka is healthy: `docker compose ps`.
- Host-run .NET apps use `localhost:9092`.
- Apps running inside Compose use `kafka:29092`.
- Start the consumer before sending the sample POST request.
- Confirm producer and consumer topic names match.

## Production considerations

Before using this design for real orders or payments, add:

1. **Transactional Outbox:** persist the order and event intent atomically in SQL Server, then publish from an outbox worker. This avoids a database commit succeeding while event publication fails.
2. **Idempotent consumer:** store processed event IDs so redelivery does not repeat business effects.
3. **Retries and Dead Letter Topic:** handle transient failures and isolate records that repeatedly fail.
4. **Event schema versioning:** evolve contracts safely across independently deployed services.
5. **Observability and security:** structured logs, metrics, tracing, TLS, SASL, ACLs and secret management.
6. **Durable storage:** replace the in-memory demo order store with SQL Server.

Kafka delivery does not automatically make an entire business workflow exactly-once. Design consumers to safely handle duplicate delivery.

## References

- [Apache Kafka documentation](https://kafka.apache.org/documentation/)
- [Confluent.Kafka .NET client](https://github.com/confluentinc/confluent-kafka-dotnet)
- [Docker Compose documentation](https://docs.docker.com/compose/)
