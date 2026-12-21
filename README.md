# ledger-core

A backend service for transferring money between accounts, built with Java and Spring Boot.

I built this project to understand how financial systems maintain consistent balances when multiple transactions happen at the same time, requests are submitted more than once, or external services become unavailable.

The main focus is transaction correctness, concurrency, and reliable event processing.

> I'm publishing the project in stages. This README describes the full local implementation and its test results. The setup and verification commands require files that aren't in the Day 1 release yet.

## Tech Stack

- **Java 21** and **Spring Boot**
- **PostgreSQL** for data storage
- **Apache Kafka** for asynchronous event processing
- **Flyway** for database migrations
- **Docker Compose** for local development
- **JUnit 5, Mockito, and Testcontainers** for testing
- **Maven** for dependency management

## Features

- Create accounts and check balances
- Transfer money between accounts
- View transaction history
- Prevent duplicate transactions using idempotency keys
- Handle concurrent transfers with optimistic locking
- Publish transaction events through Kafka
- Retry failed events and handle duplicate messages
- Authenticate users and restrict account access
- Monitor application health and metrics

## Architecture

```mermaid
flowchart TD
    A[Client] --> B[Spring Boot REST API]
    B --> C[Ledger Service]
    C --> D[(PostgreSQL)]
    D --> E[Outbox Publisher]
    E --> F[Apache Kafka]
    F --> G[Event Consumer]
    G --> D
    G --> H[Dead Letter Topic]
```

## How It Works

### Double-entry accounting

Every transfer creates two corresponding entries. Money leaving one account must equal the amount entering another.

For example, if Alice transfers $50 to Bob, their balances change as follows.

| Account | Before | Change | After |
|---|---:|---:|---:|
| Alice | $500 | −$50 | $450 |
| Bob | $200 | +$50 | $250 |
| **Total** | **$700** | **$0** | **$700** |

All monetary values are stored as integers in the smallest currency unit to avoid floating-point rounding errors.

### Duplicate requests

A client might submit the same transfer twice because of a network timeout or a repeated button click.

Each transfer requires an idempotency key. If the same request is submitted again, the API returns the original transaction ID. Reusing the key with a different amount or account returns a conflict.

### Concurrent transfers

Two requests could attempt to spend the same account balance simultaneously.

Each account has a version number that changes whenever its balance is updated. If another transaction modifies the account before the current transaction finishes, the service retries using the latest balance.

Under repeated contention, it acquires row-level locks in a consistent order.

### Kafka and the transactional outbox

A transfer could succeed in PostgreSQL while Kafka is unavailable.

To handle this, the service saves an event in an outbox table within the same database transaction as the transfer. A background publisher sends pending events to Kafka and retries failed deliveries.

The consumer tracks processed event IDs to prevent duplicate processing.

## Getting Started

### Prerequisites

- Java 21
- Docker Desktop
- Python 3.9+
- Bash, curl, and OpenSSL

### Run locally

```bash
git clone https://github.com/iamdipson/ledger-core.git
cd ledger-core
./scripts/setup
```

The setup script builds the application, generates local credentials, and starts PostgreSQL, Kafka, and the Spring Boot service.

| Service | URL |
|---|---|
| Swagger UI | [localhost:18080/swagger-ui.html](http://localhost:18080/swagger-ui.html) |
| Health Check | [localhost:18080/actuator/health](http://localhost:18080/actuator/health) |
| API Documentation | [localhost:18080/v3/api-docs](http://localhost:18080/v3/api-docs) |

## API Endpoints

| Method | Endpoint | Description |
|---|---|---|
| POST | `/api/accounts` | Create an account |
| GET | `/api/accounts/{id}` | Check account balance |
| POST | `/api/transfers` | Transfer funds |
| GET | `/api/accounts/{id}/transactions` | Get transaction history |

API requests require a bearer token. Local credentials are generated in the `.env` file.

### Example transfer

```http
POST /api/transfers
Authorization: Bearer <token>
Idempotency-Key: transfer-001
Content-Type: application/json
```

```json
{
  "source": "00000000-0000-0000-0000-000000000001",
  "destination": "00000000-0000-0000-0000-000000000002",
  "amount": 5000
}
```

The amount represents $50.00 when using cents.

Submitting the same request again with the same idempotency key returns the original transaction ID without transferring additional funds.

## Testing

Run the automated test suite with the verification script.

```bash
./scripts/verify
```

The integration tests use Testcontainers to run PostgreSQL and Kafka in isolated Docker containers.

Test cases cover the following scenarios.

- Concurrent transfers
- Insufficient account balances
- Duplicate transaction requests
- Unauthorized account access
- Database transaction rollback
- Kafka outages and recovery
- Failed message handling

### Test Results

| Metric | Result |
|---|---:|
| Tests passed | 10/10 |
| Line coverage | 97.2% |
| Branch coverage | 96.0% |

Coverage is measured using JaCoCo.

### Transaction simulation

I also included a script that submits 500 transfer requests, including 50 intentional duplicates, to check whether the ledger remains consistent under concurrent requests.

```bash
./scripts/demo
```

The following results come from a successful local run.

| Metric | Result |
|---|---:|
| Total requests | 500 |
| Duplicate requests | 50 |
| Committed transactions | 450 |
| Published events | 450 |
| Unique events processed | 450 |
| Balance drift | 0 |

The script verifies the committed transactions against PostgreSQL and checks that the total balance remains unchanged.

## Project Structure

```text
ledger-core/
├── src/
│   ├── main/
│   │   ├── java/dev/ledger/
│   │   └── resources/
│   │       └── db/
│   └── test/
├── scripts/
├── .github/workflows/
├── Dockerfile
├── compose.yaml
├── pom.xml
└── README.md
```

## Limitations

- Supports a single currency.
- Uses static bearer tokens for local authentication.
- Runs Kafka with a single broker.
- Does not integrate with external banks or payment providers.

## License

This project is licensed under the [MIT License](LICENSE).
