# Temporal TypeScript Service

A TypeScript implementation of Temporal's gRPC and HTTP Workflow and Operator APIs, with durable workflow history and task delivery. Temporal SDK workers and clients connect to it as they would to a Temporal server.

> **Status: pre-1.0.** SQLite, PostgreSQL, and MySQL have end-to-end coverage. The [support matrix](#support-matrix) describes how each backend and deployment mode is verified.

## Quick start

Requires Node.js 22 or newer.

```sh
npm install --global temporal-typescript
temporal-typescript
```

The service listens for gRPC on `127.0.0.1:7233` and for Temporal REST/JSON and Nexus HTTP traffic on `127.0.0.1:7243`, creates a `default` namespace, and stores workflow state in `./temporal.sqlite`. Point any Temporal SDK at `127.0.0.1:7233`.

To use PostgreSQL or MySQL instead of SQLite, set `TEMPORAL_DATABASE_URL`, for example `postgres://user:password@host:5432/temporal` or `mysql://user:password@host:3306/temporal`. The schema is created on first start.

SQL Visibility applies complement semantics to negated custom Search Attribute comparisons (`!=`, `NOT IN`, `NOT STARTS_WITH`), including executions where the attribute is absent.

Unary `NOT` complements a visibility expression across the SQL, Elasticsearch, and Cassandra backends. For example, `NOT (CloseTime > '2024-01-01T00:00:00Z')` includes open executions while CloseTime is pending.

The AWS and Google Cloud SDKs and `cassandra-driver` are optional dependencies. The cloud SDKs support `s3://` and `gs://` archival and the `aws-lambda`, `aws-ecs`, `aws-agentcore`, and `gcp-cloud-run` worker compute providers. They load when one of those integrations is used; `cassandra-driver` loads when the configuration selects Cassandra. For a smaller installation, run `npm install --omit=optional` and add an optional package when enabling its integration.

To build and run the compiled server:

```sh
npm run build
npm start
```

The admin Raw History V2 API returns one proto3 history blob per stored batch, the selected version history, and Cassandra history node IDs when available.

History inputs that arrive during a running Workflow Task are buffered and appended after the task's completion and commands, preserving replay order.

Queries are delivered with a pending Workflow Task when one is available, so their results include earlier workflow inputs. An idle workflow receives a standalone query task.

Batch activity operations preserve their per-target idempotency keys across History shard forwarding. `resetAttempts` and `resetHeartbeat` apply to Workflow Activities; standalone activity unpause follows its request shape.

## Support matrix

| Area | State | How it is verified |
| --- | --- | --- |
| SQLite persistence (single process) | Supported | Unit tests and the end-to-end suite on every change |
| PostgreSQL persistence | Supported | End-to-end suite against PostgreSQL 16 in CI (also run against 18) |
| MySQL 8.0 persistence | Supported; first start on an empty database takes one to three minutes while the schema is created | End-to-end suite against MySQL 8.0 in CI |
| Cassandra persistence | Experimental | Contract tests verify generated CQL against Cassandra's batch and query rules; cluster integration coverage is planned |
| Elasticsearch / OpenSearch Visibility | Experimental | Verified by unit tests |
| Multi-host deployment (separate API, History, Matching, Worker roles) | Experimental | Unit tests verify shard ownership and routing |
| Cross-cluster replication | Experimental | Covered by unit tests |

The end-to-end suite (`test/e2e.test.ts`) starts the real server process and drives it over gRPC. For each backend it covers activities and event references, list pagination, durable timers, signals, parent-close policy, and restart with graceful shutdown.

## Compatibility notes

- Archival uses operator-approved locations by default to keep stored data within configured boundaries (see [security.md](docs/security.md#archival-destinations)).
- Nexus HTTP forwarding sends only approved headers to handlers and external endpoints, keeping caller authorization, cookies, and proxy identity under the caller's control.

## Documentation

| Document | Contents |
| --- | --- |
| [docs/architecture.md](docs/architecture.md) | Components, request flow, History shard ownership, and source layout |
| [docs/deployment.md](docs/deployment.md) | Process roles, backends, multi-process setups, Nexus, and replication |
| [docs/configuration.md](docs/configuration.md) | Every environment variable |
| [docs/dynamic-config.md](docs/dynamic-config.md) | Runtime (dynamic) settings and the behavior they control |
| [docs/security.md](docs/security.md) | Threat model, authentication and authorization, TLS, and network exposure |
| [docs/operations.md](docs/operations.md) | Health checks, metrics, logs, shutdown, upgrades, and backups |
| [docs/testing.md](docs/testing.md) | Test suites, running them against real databases, and coverage |

## Development

```sh
npm ci                   # install the exact development dependencies
npm run lint             # ESLint over src, test and bench; src also gets type-aware promise checks
npm run typecheck        # service types
npm run typecheck:tests  # test types
npm test                 # unit tests and the SQLite end-to-end suite
npm run test:coverage    # the same tests with a line-coverage threshold
npm run build            # compile to dist/
npm run bench            # throughput and history-length benchmark
```

`npm run test:databases` runs the end-to-end, SQL and store contract suites against PostgreSQL and MySQL; see [docs/testing.md](docs/testing.md) for the connection settings. CI runs lint, both type checks, the build and the unit and SQLite end-to-end tests on Node.js 22 and 24 (with the coverage threshold and an `npm audit` of runtime dependencies on 24), and `test:databases` against PostgreSQL 16 and MySQL 8.0 on Node.js 24. Benchmarks and Cassandra against a real server are not run in CI. Dependabot opens weekly update pull requests for npm packages and GitHub Actions.
