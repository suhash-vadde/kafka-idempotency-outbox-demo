# Kafka Idempotency + Transactional Outbox Demo

A small, runnable Spring Boot project showing how I design event-driven services that survive retries, duplicate deliveries, and crashes — without pretending "exactly-once" is magic.

**Stack:** Java 21 · Spring Boot 3.4 · Apache Kafka · PostgreSQL · Docker Compose · JUnit 5 / Mockito

> Portfolio demo by Suhash Vadde, Senior Java Developer (telecom, retail, banking). It is intentionally small and honest: no production users, traffic, or metrics are claimed. The patterns mirror event-driven systems I have worked on professionally.

## The problem

Two classic failures in microservices:

1. **Dual-write:** save to DB, then publish to Kafka. Crash between them and the event is lost — or published for a transaction that rolled back.
2. **Duplicate delivery:** Kafka is at-least-once. Retries, rebalances, and relay crashes mean consumers *will* see the same event twice. If the handler is not idempotent, you double-charge, double-ship, double-notify.

## The solution in this repo

- **Transactional outbox:** `OrderService` writes the `orders` row and an `outbox_events` row in one local DB transaction. No direct Kafka publish in the request path.
- **Polling relay:** `OutboxRelay` publishes unpublished rows to Kafka (key = orderId, so per-order ordering holds within a partition), then marks them published. A crash between publish and mark republishes — by design.
- **Idempotent consumer:** `OrderEventConsumer` records each `idempotencyKey` in `processed_events` in the same transaction as the side effect, and acks only after that transaction commits — acking earlier would advance the offset even if the commit failed. Duplicates are acked and skipped.
- **Idempotent API:** `POST /api/orders` requires an `Idempotency-Key` header; replaying the same key returns the same order and writes no second event. Concurrent duplicates race to the unique constraint on `idempotency_key`; the loser returns the winner's order instead of a 500.
- **Retry + DLQ:** transient failures retry with backoff; poison messages go to `orders.created.v1.dlq` instead of blocking the partition.
- **Producer safety:** `acks=all` and producer idempotence enabled.

### Honest delivery semantics

Kafka transactions / exactly-once semantics (EOS) cover Kafka-to-Kafka flows. Once a database side effect is involved, the practical guarantee is **at-least-once delivery + idempotent handler = effectively-once side effects**. That is what this project demonstrates, and it is the answer I would give in a design review.

## Architecture

```mermaid
flowchart LR
  Client -->|POST /api/orders<br/>Idempotency-Key| API[OrderController]
  API --> Svc[OrderService]
  Svc -->|one DB tx| DB[(PostgreSQL<br/>orders + outbox_events)]
  Relay[OutboxRelay<br/>polling] --> DB
  Relay -->|key=orderId| Kafka[(Kafka<br/>orders.created.v1)]
  Kafka --> Consumer[OrderEventConsumer<br/>manual ack]
  Consumer -->|processed_events<br/>same tx as side effect| DB
  Consumer -. retry x3 .-> DLQ[(orders.created.v1.dlq)]
```

## Quickstart

```bash
docker compose up --build
# in another terminal — send the same request twice:
curl -s -X POST localhost:8080/api/orders \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: demo-123' \
  -d '{"customerId":"cust-1","amount":49.99}'
```

Expected: both calls return the same `orderId`; one row in `orders`, one outbox event, one `processed_events` entry. Health: `curl localhost:8080/actuator/health`

Local dev without Docker for the app: `docker compose up postgres kafka`, then `mvn spring-boot:run` (the app reaches Kafka on `localhost:9092` from the host; inside compose it uses the internal listener). Tests: `mvn test`.

Schema note: for this demo Hibernate creates the tables (`ddl-auto: update`); `docs/schema.sql` shows the equivalent DDL I would manage with Flyway in production.

## Interview talking points

- **Why not publish inside the transaction?** Kafka is not part of your DB transaction; the outbox makes the DB the source of truth and the relay eventually consistent.
- **Polling relay vs CDC (Debezium):** polling is simple and fine at moderate volume; CDC reduces latency/load but adds operational moving parts. I would start polling, measure, then decide.
- **Ordering:** key by aggregate ID; ordering is per-partition, never global. Hot partitions are the trade-off to watch.
- **Idempotency key design:** client-supplied key for APIs, event ID / business key for consumers, unique DB constraint as the last line of defense — check-then-insert alone races.
- **DLQ discipline:** a DLQ without alerting, inspection, and a replay plan is just a slower way to lose messages.
- **What I would add in production:** schema registry (Avro/JSON Schema), outbox cleanup/archival, relay leader election or `FOR UPDATE SKIP LOCKED` for multi-instance relays, consumer lag alerts, contract tests, and load testing before quoting any throughput number.

## Project layout

| Path | What it shows |
|---|---|
| `service/OrderService.java` | Atomic business + outbox write, API idempotency |
| `outbox/OutboxRelay.java` | Polling publisher, publish-then-mark |
| `kafka/OrderEventConsumer.java` | Idempotent handler, manual ack |
| `config/KafkaConfig.java` | Topics, retry + DLQ error handler |
| `src/test/...` | Duplicate-key, duplicate-event, relay tests (Mockito) |
| `docker-compose.yml` | Kafka (KRaft) + PostgreSQL + app |

## Roadmap

- [ ] Debezium CDC relay variant for comparison
- [ ] Schema registry + Avro events
- [ ] Testcontainers integration test (Kafka + Postgres)
- [ ] DLQ replay endpoint with audit trail
- [ ] Prometheus metrics: outbox lag, duplicate rate, DLQ depth

## License

MIT — see [LICENSE](LICENSE). Contributions welcome, see [CONTRIBUTING.md](CONTRIBUTING.md).
