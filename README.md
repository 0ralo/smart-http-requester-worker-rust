# Smart HTTP Requester · Rust Worker

The Rust worker for [Smart HTTP Requester](https://github.com/0ralo/smart-http-requester) consumes tasks from RabbitMQ, sends HTTP requests, and stores the results in PostgreSQL.

**Go and Rust workers can share `tasks.queue`.** Either worker can pick up a retry, even if the other handled the first attempt.

## Prerequisites

1. Apply Python migrations `0001` through `0006` in order for a new deployment. For an existing database, follow the API upgrade guide.
2. Start the Python relay with `python -m outbox` or run the API in embedded mode. It declares the main queue, seven retry queues and the terminal queue.
3. Point the API and both workers at the same PostgreSQL database and RabbitMQ virtual host (vhost). The worker needs permission to consume from `tasks.queue`, publish to `tasks.dlx`, declare `tasks.dlq`, and bind it to the exchange.

### Upgrading an existing deployment

1. Pause task creation. Let the old workers drain the main queue and all retry queues.
2. Review tasks still in `running` or `BEFORE RMQ`, then stop all old workers.
3. Apply any outstanding migrations. Start the relay and updated consumers together before resuming submissions.

Two changes matter during an upgrade.

- **Retry messages** now include `expected_count`. A legacy retry arriving from a TTL queue without this field goes to `tasks.dlq` for manual review. Its database row may remain in `pending`.
- **Timestamps** in `updated_at` have no time zone in the API schema. Both workers now write and compare these values in UTC. Existing timestamps are left unchanged.

## Configuration and startup

Tested with Rust 1.96.0. Run the commands from the project root. The worker reads [Settings.yml](Settings.yml), which includes defaults for local development.

| Setting | Purpose |
| --- | --- |
| `database` | PostgreSQL host, port, database name, and credentials |
| `rabbitmq` | RabbitMQ host, port, and credentials |
| `rabbitmq.vhost` | RabbitMQ virtual host. Use `"/"` for the default vhost in YAML. |
| `worker.name` | RabbitMQ consumer tag |

```sh
SQLX_OFFLINE=true cargo build --locked
SQLX_OFFLINE=true cargo run --locked
```

The `.sqlx/` directory contains metadata for five queries, so SQLx can check them at build time without connecting to PostgreSQL. The running worker still needs PostgreSQL and RabbitMQ.

When updating an existing checkout, replace `src/`, `.sqlx/`, `Cargo.toml`, and `Cargo.lock` together. Keep your local configuration. After changing SQL, set `DATABASE_URL` to a database with the project migrations applied and run `cargo sqlx prepare` with a compatible version of `sqlx-cli`.

The Docker image includes a sample `/Settings.yml`. Mount your own file read-only at that path and use service addresses reachable from the container. Keep production credentials out of the image and repository.

### Code layout

| File | Responsibility |
| --- | --- |
| [src/main.rs](src/main.rs) | Consumer loop, concurrency limits, ACK/NACK, and shutdown. |
| [src/worker.rs](src/worker.rs) | Message parsing, attempt execution, and redelivery handling. |
| [src/db.rs](src/db.rs) | Atomic claims, attempt checks, and updates after success or failure. |
| [src/http.rs](src/http.rs) | HTTP client, checks on IP literals and DNS results, and response size limits. |
| [src/rmq.rs](src/rmq.rs) | Consumer setup, publisher confirms, retries, and dead-letter routing. |
| [src/configs.rs](src/configs.rs) and [src/schemas.rs](src/schemas.rs) | Configuration, task records, and message types. |

## How the worker processes a task

The API sends only the task ID for the first attempt. Each retry includes `expected_count`, the number of attempts that have already started. For a task with `max_attempts = 2`, the worker can claim either of these messages when the row matches the corresponding condition.

| Delivery | Message body | Required row state |
| --- | --- | --- |
| First attempt | `{"task_id":"0886a968-178e-46ae-ba5b-ee763be00605"}` | `pending` and `attempt_count = 0` |
| Retry | `{"task_id":"0886a968-178e-46ae-ba5b-ee763be00605","expected_count":1}` | `pending` and `attempt_count = 1` |

1. **Claim the task.** A conditional `UPDATE … RETURNING` changes `pending` to `running` and increments `attempt_count` if the count matches the message and the task has attempts left. If two consumers receive duplicates, only the one that gets the row back sends the HTTP request.
2. **Send the request.** The claim transaction finishes before HTTP starts. The worker can save the outcome only if the task ID, `running` status, and attempt number still match. Saving the outcome leaves the counter unchanged.
3. **Record the outcome.** A valid 2xx response sets the status to `done` and stores `{"result":"response text"}`. On failure, the worker stores `{"error":"reason"}` and sets the status to `pending` for a retry or `failed` for a permanent error or an exhausted attempt limit. Duplicate deliveries for completed, failed, or canceled tasks never trigger another HTTP request.
4. **Acknowledge the delivery.** When a retry or dead-letter message is needed, the worker publishes it with persistent delivery and mandatory routing, checks for a returned message, and waits for broker confirmation before acknowledging the original delivery. If a database operation or publication fails, the worker waits one second and sends a NACK with `requeue=true`.

## HTTP behavior

| Setting | Behavior |
| --- | --- |
| Methods | GET, POST, PUT, PATCH, DELETE |
| Request data | Headers and body may be `NULL`. Headers must be a JSON object with string values. |
| Timeouts | 30 seconds for the request, including up to 10 seconds to connect |
| Successful responses | Up to 4 MiB of UTF-8 text with no NUL bytes |
| Retry policy | GET, PUT, and DELETE can retry after network or read errors, HTTP 408, HTTP 429, or 5xx responses. |
| Attempt limit | The initial attempt counts toward `max_attempts`. The updated API and database require 1–20. |

The worker never schedules automatic retries for POST or PATCH. The remote service may have completed the operation even if the response was lost. Safe retries for these methods require the receiving service to support idempotency.

The client disables automatic redirects, ignores environment proxies and checks destination IPs before connecting. The worker embeds the same denied networks as the bundled Python service, with IPv6 limited to `2000::/3` minus the exclusions. Keep all copies synchronized when changing network policy. Configure egress rules independently.

## RabbitMQ routing

| Purpose | Exchange | Routing key | Queue |
| --- | --- | --- | --- |
| Initial delivery from the API | `tasks.exchange` | `tasks.queue` | `tasks.queue` |
| Delayed retry | `tasks.dlx` | `tasks.retry.Ns` | `tasks.retry.Ns` |
| Return after TTL expires | `tasks.dlx` | `tasks.queue` | `tasks.queue` |
| Terminal failure or manual review | `tasks.dlx` | `failed` | `tasks.dlq` |

`N` is the delay in seconds. The sequence is 1, 2, 4, 8, 16, 32, and 64. The delay stays at 64 seconds from the seventh retry onward. The worker uses the attempt number to select the delay and currently ignores `Retry-After`.

Messages in `tasks.dlq` contain the JSON fields `task_id`, `attempts`, and `error`.

## Recovery and shutdown

- **Legacy deliveries.** The current Python outbox only publishes committed rows. For an older producer the worker still waits up to 6.35 seconds for a missing row or a `BEFORE RMQ` transition before routing the message to `tasks.dlq`.
- **Interrupted attempts.** If a process stops after a database update but before ACK, redelivery can restore a missing retry or failure notification. On a matching redelivery, the worker treats a `running` attempt older than 60 seconds as interrupted. GET, PUT, and DELETE can retry within the attempt limit. For POST and PATCH, the worker records `failed` and reports that the remote outcome is unknown.
- **Shutdown.** Each instance allows up to five unacknowledged deliveries. On Unix, SIGINT or SIGTERM stops intake and gives active handlers up to 50 seconds to finish. Allow at least one minute for container shutdown. Configure a restart policy because the process exits with an error if it loses its RabbitMQ connection.

**Delivery guarantees.** The database claim is atomic. The Python relay publishes committed tasks, scans for interrupted attempts older than 90 seconds and supplies backup retries if the normal TTL path fails. Duplicate messages remain possible. HTTP effects are outside the database transaction.

## Tests

Run these checks from the project root without external services.

```sh
cargo fmt --check
SQLX_OFFLINE=true cargo clippy --locked --all-targets --all-features -- -D warnings
SQLX_OFFLINE=true cargo test --locked
```

For the full suite, set `TEST_DATABASE_URL` and `TEST_RMQ_URL`. Use a dedicated test database with the migrations applied and an empty RabbitMQ vhost with the API topology and no other consumers. For Lapin's default vhost, end the AMQP URI with `/%2f`. The integration tests create and delete their own database rows and consume messages from `tasks.queue`. Stop all consumers and the Python relay before running this suite.

```sh
SQLX_OFFLINE=true cargo test --locked -- --include-ignored --test-threads=1
```

The suite covers ten concurrent claims on one task, stale results, different database session time zones, duplicate deliveries, a delayed retry after HTTP 503, and unroutable publications. The test client resolves `fixture.test` to a local HTTP server. The production client blocks loopback addresses.
