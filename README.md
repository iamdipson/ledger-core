# ledger-core

A single-currency transfer service built with Java 21, Spring Boot 3.5, Spring JDBC, PostgreSQL 16 and Apache Kafka 3.9. PostgreSQL owns the ledger. Kafka distributes committed transfer IDs to an audit consumer. Broker availability is independent of the transfer commit.

## Architecture

```mermaid
flowchart LR
  Client -->|Bearer token| API[Spring MVC]
  API -->|One transaction| DB[(PostgreSQL)]
  DB -->|Pending outbox rows| P[Publisher]
  P -->|Transfer UUID| K[Kafka]
  K --> C[Audit consumer]
  C -->|Unique receipt| DB
  C -->|Retries exhausted| D[ledger.transfers.DLT]
```

- **Accounting.** Amounts are positive signed 64-bit integers in minor units. One journal row identifies two different accounts and one amount. The `entries` view projects the debit and credit with opposite signs. Each stored balance must equal its opening balance plus the sum of its entries.
- **Concurrency.** Version-checked updates run in UUID order. A stale version rolls back the entire transaction. After three optimistic conflicts with jittered retries, the final attempt locks both rows in the same UUID order before reading balances. An unresolved conflict returns HTTP 503.
- **Idempotency.** A transaction-scoped PostgreSQL advisory lock serializes a user's requests for one key. A unique constraint backs it up. SHA-256 covers the parsed source, destination and amount. Replaying a committed request returns its original ID. Changed inputs return 409. Failed requests leave the key available.
- **Delivery.** The outbox commits with the journal and balances. A scheduled publisher locks one pending row at a time with `SKIP LOCKED`, waits for broker acknowledgement and records delivery. Failed sends retry indefinitely with delays capped at 64 seconds. A crash after acknowledgement can cause redelivery. The consumer inserts a receipt keyed by transfer ID before committing the offset. Failed processing retries at 200, 400 and 800 ms before dead-lettering.

## Local operation

Requires a JDK 21, Docker with Compose v2 or later, Bash, curl, OpenSSL and Python 3.9+. Maven Wrapper supplies Maven 3.9.11. On macOS the scripts select the project-local Corretto 21 installation when present, then fall back to the system Java 21 installation.

```sh
scripts/setup
curl -fsS http://localhost:18080/actuator/health
```

Setup generates a private `.env` from `.env.example` on first use, builds the executable JAR and starts Compose. Keep this file with the local volumes. Flyway creates the schema and seeds Alice and Bob with 1,000,000 units each. For an empty ledger, set `MIGRATIONS=classpath:db/migration` before first startup on a fresh database.

Only the HTTP port binds to the host, on loopback. Compose limits the JVM service to 576 MiB, Kafka to 768 MiB and PostgreSQL to 384 MiB. Use `docker compose down` to stop the stack while retaining its volumes.

## API

[Swagger UI](http://localhost:18080/swagger-ui.html) accepts the raw token from `.env` through **Authorize**. [OpenAPI JSON](http://localhost:18080/v3/api-docs) and health are public. Account reads, history and debits require ownership. Credits can target another user's account. New accounts open at zero.

```sh
. ./.env
api=http://localhost:18080/api
auth="Authorization: Bearer $ALICE_TOKEN"
alice=00000000-0000-0000-0000-000000000001
bob=00000000-0000-0000-0000-000000000002

curl -fsS -H "$auth" -X POST "$api/accounts"
curl -fsS -H "$auth" "$api/accounts/$alice"
curl -fsS -H "$auth" -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: example-001' \
  -d "{\"source\":\"$alice\",\"destination\":\"$bob\",\"amount\":125}" "$api/transfers"
curl -fsS -H "$auth" "$api/accounts/$alice/transactions?limit=20&offset=0"
curl -fsS -H "$auth" http://localhost:18080/actuator/metrics
```

Transfer keys allow 1–100 letters, digits, dots, underscores, colons or hyphens. Invalid requests return 400, missing credentials 401, ownership violations 403, unknown accounts 404 and insufficient funds or balance overflow 422.

Logs are JSON on stdout. Micrometer exposes HTTP and JVM metrics and records `ledger.conflicts`, `ledger.publish.failures` and `ledger.received` when observed. Health reports application and database availability. Monitor pending outbox rows separately for delivery lag.

## Verification

```sh
scripts/verify
scripts/demo
```

Verification runs JUnit 5 and Mockito with isolated PostgreSQL and Kafka Testcontainers. JaCoCo enforces 90% aggregate line coverage and writes `target/site/jacoco/index.html`. Tests exercise concurrent spending, simultaneous replays, authorization, input validation, transaction rollback, broker pause and recovery, duplicate delivery and dead-letter routing.

The demo requires the seeded Compose stack and exclusive use of the sample accounts. Six workers submit a deterministic shuffle of 450 transfers and 50 repeated requests. Each run uses a fresh key prefix. The script checks response IDs, committed rows, publication acknowledgements and unique receipts, then reconciles all balances against journal entries. Runs retain their history.

### Verified results

Local ARM64 run with Java 21 and Docker Desktop. Demo key prefix `d637bf1d-5819-47a2-b632-a2fafc186cfe`.

| Measurement | Result |
| --- | ---: |
| JUnit tests passed | 10 of 10 |
| JaCoCo lines | 140 of 144 (97.2%) |
| JaCoCo branches | 48 of 50 (96.0%) |
| HTTP requests / intentional duplicates | 500 / 50 |
| Committed transfers | 450 |
| Published outbox rows / unique receipts | 450 / 450 |
| Absolute reconciliation drift | 0 minor units |

## Limitations

The local deployment uses two static bearer tokens, HTTP on loopback and a single Kafka broker without replication. It has no external funding endpoint, currency conversion or token lifecycle management. Event delivery is at least once, with no guarantee of global transfer order. Journal rows, outbox records and receipts have no automatic retention policy. The demo checks correctness under a fixed workload.
