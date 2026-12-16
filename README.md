# Cashtag verifier

A standalone Go worker for [BNT-101](https://zagnu-bounty-website.vercel.app/bounties/101). It compares the Cashtag on a linked Cash App customer with the handle recorded at enrollment. PostgreSQL schedules rechecks across replicas. Kafka carries state changes for review.

**Access boundary** — This service needs a permitted Cash App Pay Partner client with `CUSTOMERS_READ` and a trusted customer ID for each linked user. A Cashtag alone yields `needs_link`. The worker cannot attest to a payment, change a destination or remove an order book entry. See [endpoint research](research.md) and the [backend handoff](INTEGRATION.md).

## Try the release without credentials

Download the `standalone-verifier` artifact from a successful GitHub Actions run and extract it. Verify the checksums, then unzip the package for your platform. On Linux run `./cashtag-verifier demo`. On Windows use `.\cashtag-verifier.exe demo`. From a Go checkout use `go run . demo`.

The command uses synthetic HTTP responses entirely in memory. It exercises request signing, parsing, outage handling, two spaced mismatches and recovery. The elapsed time is simulated. It never reads a real customer, opens a network connection or writes a database. See the [release guide](RELEASE.md) for packaging, container startup and checks before deployment.

## Run the test suite

Use Go 1.26 or later and a disposable local PostgreSQL database. The tests use synthetic data, a local TLS server and a Kafka protocol test broker. No Cash App credentials or external broker are required.

```sh
go mod download
go test ./...                         # skips database tests without TEST_DATABASE_URL
createdb verifier_test
export TEST_DATABASE_URL='postgres:///verifier_test?host=/var/run/postgresql&sslmode=disable'
go test -race -count=1 -cover -timeout=120s ./...
go vet ./...
promtool check rules ops/alerts.yml
promtool test rules ops/alerts_test.yml
```

For TCP, set the test URL to your local PostgreSQL connection string using 127.0.0.1. Each integration test creates and drops its own random schema. The race detector requires cgo and a supported compiler. CI uses Linux. The last two commands use Prometheus promtool to validate alert rules and simulate failing and healthy scrapes.

## Start the worker

1. Provision a dedicated database for this environment and Cash App client. Supply `DATABASE_URL` through your secret manager. Run `migrate` as the migration role. Repeated and concurrent runs are safe for the same version.
2. Create the Kafka topic `cashtag.verification.v1`. Grant the worker produce access. Configure the worker environment below and switch to the runtime database role.
3. Start the binary. Load a synthetic sandbox link through [set_binding](INTEGRATION.md) using a separate trusted enrollment adapter. The first check is due immediately.

```sh
go build -trimpath -o cashtag-verifier .
./cashtag-verifier migrate
# Switch from migration credentials to runtime credentials before starting.
./cashtag-verifier
```

The [Dockerfile](Dockerfile) packages the tested static Linux binary as an unprivileged container. For EKS, run migration as a one-off Job and the worker as a Deployment. Inject secrets at runtime. Keep the monitoring port private and allow SIGTERM at least 30 seconds for shutdown.

| Setting | Behavior |
| --- | --- |
| `DATABASE_URL` | PostgreSQL connection URI. Use `sslmode=verify-full` with a trusted CA for remote databases. Production requires verified TLS. |
| `CASH_ENV` | Defaults to `sandbox`. Only `production` selects api.cash.app. No arbitrary hosts or redirects. |
| `CASH_CLIENT_ID`, `CASH_KEY_ID`, `CASH_SECRET` | Partner client ID, key identifier and signing secret. Use separate credentials per environment. |
| `CASH_REGION` | Supported three-letter Cash App region such as `PDX`. |
| `KAFKA_BROKERS` | Comma-separated bootstrap host and port pairs. |
| `KAFKA_USER`, `KAFKA_PASSWORD` | SASL SCRAM-SHA-512 over TLS. Plaintext requires `KAFKA_LOCAL=true` in sandbox with loopback IP brokers only. |
| `WORKERS` | Concurrent checks per replica, 1–32, default 4. |
| `QPS` | Fleet admission limit per database, 1–50, default 5. Set identically on all replicas within the permitted quota. |
| `LISTEN` | Monitoring listener, default `127.0.0.1:9090`. Bind a private pod interface for external probes. |

## Failure behavior

- Healthy records run every 6 hours with up to 30 minutes of jitter. Each request has a five-second deadline and a 64 KiB response limit.
- Transport failures, 408, 429 and server failures get at most four attempts per cycle. Retry delays use equal jitter over 1–2, 2–4 and 4–8 seconds. After exhaustion the next cycle starts in 30–35 minutes. Retries are scheduled in PostgreSQL, so a restart preserves the budget.
- Throttling pauses the fleet for at least 30 seconds. The worker respects valid Retry-After dates and seconds up to 24 hours. A run of five transport or service failures pauses checks for one minute. Authentication and protocol errors pause checks for five minutes.
- An expired 45-second lease permits recovery. A late answer cannot commit after expiry, a newer claim, a handle edit or an unlink. A provider failure never creates a mismatch or clears the previous successful verification time.

## Operate and monitor

Serve `/live`, `/ready` and `/metrics` only inside the trusted network. Readiness checks database availability and schema. Kafka outages leave verification running with durable pending notifications. Scrape every 15 seconds under job `cashtag-verifier`. Load [the Prometheus rules](ops/alerts.yml) and route warnings to the operations team and critical alerts to on-call through Alertmanager.

| Signal | Response |
| --- | --- |
| Overdue checks | Inspect provider pauses and database latency. Size the fleet for the number of active bindings divided by 21,600 seconds, plus headroom for failures. Additional replicas share the rate limit. |
| Outbox age | Check broker certificates, ACLs and topic availability. Leave pending rows intact. |
| Provider pause or repeated failures | Verify region, permissions, clock and signing against sandbox. In a widespread incident stop workers and preserve bindings. |
| Review count | Inspect the current version in the restricted database. Route suspect or unavailable links to re-verification. Treat a sudden surge as a provider incident. |

The JSON logs and metrics exclude Cashtags, customer identifiers, bodies and credentials. Restrict database access and avoid logging SQL bind arguments. To roll back, scale the worker to zero and stop consuming its topic. Keep data for reconciliation before retiring the schema.
