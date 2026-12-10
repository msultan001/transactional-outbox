# Transaction Outbox Pattern

A Go microservices reference implementation of the **Transactional Outbox** and **Inbox** patterns using PostgreSQL and Redis Streams.

## Why the Transaction Outbox Pattern?

In event-driven systems, a service often needs to update its own database and publish an event to a message broker (such as Redis Streams or Kafka). Performing these two operations separately creates the **dual-write problem**:

- If the database commit succeeds but publishing to the broker fails, downstream services never receive the event.
- If the event is published first and the database transaction rolls back, downstream services react to data that does not exist.

The **Transaction Outbox Pattern** solves this by writing the business state and the outgoing event into the same database transaction. A background relay process then reads unpublished events from the outbox table and publishes them reliably to the message broker. On the receiving side, the **Inbox Pattern** records processed event IDs to guarantee idempotent consumption under at-least-once delivery.

---

## How This Project Implements It

This project consists of two Go services communicating asynchronously through PostgreSQL and Redis Streams:

1. **Order Service** (`services/order`)
   - Exposes an HTTP endpoint (`POST /orders` on `:8000`, configurable via `HTTP_ADDR`).
   - Inserts a new row into `orders` and an `order.created` row into `outbox_events` (`published = false`) inside a single PostgreSQL transaction.
   - Runs a background **Outbox Relay** goroutine that polls `outbox_events` every `1s` in batches of `50` using `SELECT ... FOR UPDATE SKIP LOCKED`, publishes unpublished events to the `orders` Redis Stream, and marks them `published = true` in the same transaction.

2. **Notification Service** (`services/notification`)
   - Consumes events from the `orders` Redis Stream using consumer group `orders.group` (`consumer-1`).
   - Reclaims stale unacknowledged messages (`XAUTOCLAIM` after `30s` idle) before reading new ones (`XREADGROUP`).
   - Inserts the event ID into `inbox_events` (`ON CONFLICT (event_id) DO NOTHING`) to prevent duplicate processing, writes a row to `notifications`, and acknowledges the message (`XACK`).
   - Checks `XPENDING` delivery count on failure and routes poison messages to `orders.dlq` after `5` failed deliveries.

### Role of the Outbox and Inbox Tables

| Table | Service | Purpose |
| :--- | :--- | :--- |
| `outbox_events` | Order | Stores events (`id`, `order_id`, `event_type`, `payload`, `published`) atomically with `orders` inserts so no event is lost if Redis is temporarily unavailable. |
| `inbox_events` | Notification | Stores processed `event_id` values (`PRIMARY KEY`) to deduplicate redelivered messages and ensure idempotent handling. |

---

## Architecture

### High-Level Architecture

```mermaid
flowchart LR
    Client["Client (HTTP)"] -->|POST /orders| OrderSvc["Order Service"]

    subgraph PostgreSQL["PostgreSQL"]
        Orders[("orders")]
        Outbox[("outbox_events")]
        Inbox[("inbox_events")]
        Notifications[("notifications")]
    end

    OrderSvc -->|"1. Single DB Tx"| Orders
    OrderSvc -->|"1. Single DB Tx"| Outbox

    Relay["Outbox Relay (1s Poll)"] -->|"2. Read unpublished"| Outbox
    Relay -->|"4. Mark published = true"| Outbox
    Relay -->|"3. XADD"| Redis["Redis Streams (orders / orders.group)"]

    Redis -->|"5. XREADGROUP / XAUTOCLAIM"| Consumer["Notification Consumer"]
    Consumer -->|"6. Deduplicate (ON CONFLICT DO NOTHING)"| Inbox
    Consumer -->|"7. Insert notification"| Notifications
    Consumer -->|"8. XACK"| Redis
```

### Event Lifecycle

```mermaid
sequenceDiagram
    autonumber
    participant Client
    participant OrderSvc as Order Service
    participant PG as PostgreSQL
    participant Relay as Outbox Relay
    participant Redis as Redis Streams
    participant NotifSvc as Notification Service

    Client->>OrderSvc: POST /orders (customer_id)
    OrderSvc->>PG: BEGIN TX
    OrderSvc->>PG: INSERT INTO orders
    OrderSvc->>PG: INSERT INTO outbox_events (published = false)
    OrderSvc->>PG: COMMIT TX
    OrderSvc-->>Client: 201 Created

    loop Every 1 second
        Relay->>PG: SELECT ... FROM outbox_events WHERE published = false
        Relay->>Redis: XADD orders (id, event_type, payload)
        alt Publish succeeds
            Relay->>PG: UPDATE outbox_events SET published = true
        else Publish fails
            Relay-->>Relay: Stop batch and retry on next tick
        end
    end

    loop Consumer poll loop
        NotifSvc->>Redis: XAUTOCLAIM (idle >= 30s) or XREADGROUP (block 8s)
        Redis-->>NotifSvc: Event message
        NotifSvc->>PG: INSERT INTO inbox_events ON CONFLICT DO NOTHING
        alt New event
            NotifSvc->>PG: INSERT INTO notifications
            NotifSvc->>Redis: XACK orders orders.group
        else Duplicate event
            NotifSvc-->>NotifSvc: Skip notification insert
            NotifSvc->>Redis: XACK orders orders.group
        end
    end
```

### Delivery Guarantees, Retries, and Idempotency

- **Publishing & Retries:** The Outbox Relay claims up to `50` unpublished rows per tick using `FOR UPDATE SKIP LOCKED` so multiple relay instances do not double-publish the same rows. If `XADD` fails, it stops the current batch and leaves remaining rows `published = false` for the next 1-second tick.
- **At-Least-Once Delivery:** The Notification Service reads with `NoAck: false` and only sends `XACK` after `ProcessEvent` returns `nil`.
- **Pending Message Recovery & DLQ:** If the Notification Service crashes or fails before acknowledging a message, the entry remains in Redis Streams' Pending Entries List (PEL) and is reclaimed by `XAUTOCLAIM` after `30s` of idle time. If a message fails `5` deliveries (`XPENDING` retry count), it is moved to the `orders.dlq` stream and acknowledged from `orders`.
- **Idempotency:** `inbox_events.event_id` is a primary key. `CreateInbox` uses `INSERT ... ON CONFLICT (event_id) DO NOTHING`. If a message is redelivered (for example, if the service crashed after DB write but before `XACK`), the conflict check detects the duplicate, skips inserting into `notifications`, and acknowledges the Redis message.
- **Graceful Shutdown:** Both services listen for `SIGINT` and `SIGTERM`, draining the HTTP server and background polling loops cleanly before closing database and Redis connections.

---

## Project Structure

```text
.
├── docker-compose.yml              # PostgreSQL 16 and Redis 7 containers
├── makefile                        # Shortcuts to start/stop Docker services
├── migrations/                     # Goose SQL migrations for orders, outbox, inbox, notifications
└── services/
    ├── common/
    │   ├── config/                 # Environment variable loader
    │   ├── db/                     # pgxpool transaction helper (Txmanager)
    │   ├── queue/                  # Redis Stream group setup and XADD publisher
    │   └── model.go                # Shared domain/event structs
    ├── order/
    │   ├── cmd/main.go             # HTTP server (:8000) + Outbox Relay startup
    │   └── internal/
    │       ├── handler/            # HTTP handler for POST /orders
    │       ├── model/              # Order DTOs and models
    │       ├── outbox/             # OutboxRelay polling and Redis publishing
    │       ├── repository/         # PostgreSQL queries for orders and outbox_events
    │       └── service/            # Order creation business logic
    └── notification/
        ├── cmd/main.go             # Redis consumer startup
        └── internal/
            ├── inbox/              # Redis Stream consumer (XReadGroup, XAutoClaim, XAck)
            ├── model/              # InboxEvent and Notification models
            ├── repository/         # PostgreSQL queries for inbox_events and notifications
            └── service/            # Polling loop and idempotent event processing
```

---

## Getting Started

### Prerequisites

- **Go** (1.23+ or matching `go.mod`)
- **Docker** and **Docker Compose**
- **[goose](https://github.com/pressly/goose)** CLI (for running database migrations)

### 1. Environment Variables

Create a `.env` file in the repository root based on `.env.example`:

```bash
cp .env.example .env
```

For local development, set your PostgreSQL and Redis connection details:

```env
POSTGRES_USER=<db_user>
POSTGRES_PASSWORD=<db_password>
POSTGRES_DB=<db_name>
DB_URL=postgres://<db_user>:<db_password>@localhost:5432/<db_name>?sslmode=disable
REDIS_URL=localhost:6379
HTTP_ADDR=:8000
```

Both services load `DB_URL`, `REDIS_URL`, and `HTTP_ADDR` via `services/common/config`.

### 2. Start PostgreSQL and Redis

```bash
docker compose up -d
```

Or using the included `makefile`:

```bash
make docker-up
```

Verify both containers are running:

```bash
docker ps
```

### 3. Run Database Migrations

Apply the SQL migrations in `migrations/` using `goose`:

```bash
goose -dir migrations postgres "postgres://<db_user>:<db_password>@localhost:5432/<db_name>?sslmode=disable" up
```

This creates the `orders`, `outbox_events`, `notifications`, and `inbox_events` tables.

### 4. Run the Services

Open two terminals from the repository root.

**Terminal 1 — Order Service (HTTP API on `:8000` + Outbox Relay):**

```bash
go run ./services/order/cmd/main.go
```

**Terminal 2 — Notification Service (Redis Stream Consumer):**

```bash
go run ./services/notification/cmd/main.go
```

Both services automatically ensure the `orders` Redis Stream and `orders.group` consumer group exist on startup.

---

## Testing the Flow

Send a `POST /orders` request with a valid `CustomerID` UUID:

```bash
curl -X POST http://localhost:8000/orders \
  -H "Content-Type: application/json" \
  -d '{"CustomerID": "11111111-1111-1111-1111-111111111111"}'
```

Expected behavior:
1. The Order Service returns `201 Created` and writes to `orders` and `outbox_events` (`published = false`).
2. Within 1 second, the Outbox Relay publishes the event to the `orders` Redis Stream and sets `published = true`.
3. The Notification Service consumes the event, records it in `inbox_events`, inserts a row into `notifications`, and acknowledges the message in Redis.

You can inspect the resulting database rows in PostgreSQL:

```bash
psql "postgres://<db_user>:<db_password>@localhost:5432/<db_name>?sslmode=disable" -c "SELECT id, order_id, event_type, published FROM outbox_events;"
psql "postgres://<db_user>:<db_password>@localhost:5432/<db_name>?sslmode=disable" -c "SELECT event_id, event_type, processed_at FROM inbox_events;"
psql "postgres://<db_user>:<db_password>@localhost:5432/<db_name>?sslmode=disable" -c "SELECT id, order_id, message FROM notifications;"
```

---

### Run Unit Tests

```bash
go test ./...
```

---

## Possible Future Improvements

The following enhancements are not yet implemented in the current codebase:

- **Transactional Inbox + Notification Write:** Update `services/notification/internal/repository/repo.go` to use `db.Conn(ctx, i.db)` so `CreateInbox` and `CreateNotification` execute on the same `pgx.Tx` started by `txmanager.WithTx`.
- **Integration Tests:** Add end-to-end tests against PostgreSQL and Redis containers.
