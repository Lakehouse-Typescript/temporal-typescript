# Temporal TypeScript — Storage and deployment guide

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md)

[Check server readiness](#check-server-readiness) · [Support matrix](#support-matrix) · [Server defaults and configuration](#server-defaults-and-configuration) · [Configure an embedded server](#configure-an-embedded-server) · [Documentation](#documentation) · [Check error types](#check-error-types) · [Development](#development)

## Check server readiness

The CLI also runs as `temporal-ts` or `temporal-typescript`.

For a script, bound the wait and verify the response body before
starting the worker. This command retries connection failures during
startup and exits successfully once the service reports `SERVING`.

```sh
node --input-type=module <<'JS'
import { setTimeout as sleep } from 'node:timers/promises';

const signal = AbortSignal.timeout(30_000);
while (true) {
  try {
    const response = await fetch('http://127.0.0.1:7260/healthz', { signal });
    const { status } = await response.json();
    if (response.ok && status === 'SERVING') break;
  } catch (error) {
    if (error.cause?.code !== 'ECONNREFUSED') throw error;
  }
  await sleep(250, undefined, { signal });
}
JS
```

For Node.js tests and applications, the [programmatic API](embedding.md) starts and closes the service in the current process.

To connect to PostgreSQL or MySQL, set `TEMPORAL_DATABASE_URL`, for example `postgres://user:password@host:5432/temporal` or `mysql://user:password@host:3306/temporal`. The schema is created on first start.

For negated Visibility filters (`!=`, `NOT IN`, `NOT STARTS_WITH`, `NOT (...)`), each backend has its own rule for absent attributes.

- SQL databases and Cassandra usually require the attribute to be present. To include open executions, use `NOT (CloseTime > '2024-01-01T00:00:00Z') OR CloseTime IS NULL`. Negated comparisons on `KeywordList` and `Text` also include executions where the attribute is absent.
- Elasticsearch and OpenSearch include them for custom Search Attributes and for `NOT (...)`.

The AWS and Google Cloud SDKs and `cassandra-driver` are optional peer dependencies. Install the packages for your integrations alongside `temporal-typescript`, for example `npm install temporal-typescript cassandra-driver`. The cloud SDKs support `s3://` and `gs://` archival and the `aws-lambda`, `aws-ecs`, `aws-agentcore`, and `gcp-cloud-run` worker compute providers. They load when one of those integrations is used; `cassandra-driver` loads when the configuration selects Cassandra. SQLite, PostgreSQL and MySQL work with the default installation.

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
| SQLite persistence (single process) | Supported | Unit tests and live end-to-end tests on every change |
| PostgreSQL persistence | Supported | On-demand end-to-end and database contract tests against PostgreSQL 16 |
| MySQL 8.0 persistence | Supported; first start on an empty database takes one to three minutes while the schema is created | On-demand end-to-end and database contract tests against MySQL 8.0 |
| Cassandra persistence | Supported | Store contracts plus live end-to-end tests against Cassandra 5.0.9 |
| Elasticsearch Visibility | Supported | Live end-to-end tests against Elasticsearch 9.6.0 |
| OpenSearch Visibility | Supported | Live end-to-end tests against OpenSearch 3.10.1 |
| Multi-host deployment (separate API, History, Matching, Worker roles) | Supported | Live split-role test against PostgreSQL 16 |
| Cross-cluster replication | Supported | Live two-cluster test covering namespace and workflow replication, failover, and replication in the new direction |

The end-to-end suite (`test/e2e.test.ts`) starts the real server process and drives it over gRPC. For each backend it covers activities and event references, list pagination, durable timers, signals, parent-close policy, and restart with graceful shutdown.

## Server defaults and configuration

- Archival uses operator-approved locations by default to keep stored data within configured boundaries (see [security.md](security.md#archival-destinations)).
- Nexus HTTP forwarding sends only approved headers to handlers and external endpoints, keeping caller authorization, cookies, and proxy identity under the caller's control.
- Visibility queries support up to 16,384 characters and 4,096 tokens, keeping query planning bounded across storage backends.
- To enable cross-namespace workflow commands, turn on the global setting described in [dynamic configuration](dynamic-config.md). It defaults to off.

## Configure an embedded server

In TypeScript, `await using server = await startTemporalServer({ config })`
keeps the service alive for the enclosing scope. Scope exit and an explicit
`server.close()` share the same shutdown promise.

`startTemporalServer({ config: { TEMPORAL_HTTP_PORT: 7243,
TEMPORAL_SHUTDOWN_TIMEOUT: { milliseconds: 30000 } } })` accepts numeric
ports from 1 through 65,535 and a shutdown duration from 1,000 through
600,000 milliseconds. These values become `"7243"` and `"30000ms"` in the
instance's configuration. CLI-style strings work in the same object.

For embedded instances, pass booleans for `TEMPORAL_METRICS_ENABLED` and
`TEMPORAL_VERSION_CHECK_DISABLED`. Supply `TEMPORAL_MATCHING_TARGETS` as
a list such as `["a:7235", "b:7235"]` and `TEMPORAL_CHASM_MODULES` as an array
of module paths. The server trims each entry and joins them with commas.

## Documentation

| Document | Contents |
| --- | --- |
| [docs/architecture.md](architecture.md) | Components, request flow, History shard ownership, and source layout |
| [docs/deployment.md](deployment.md) | Process roles, backends, multi-process setups, Nexus, and replication |
| [docs/configuration.md](configuration.md) | Every environment variable |
| [docs/cron-workflows.md](cron-workflows.md) | Cron syntax, time zones, and recurring run lifecycle |
| [docs/dynamic-config.md](dynamic-config.md) | Runtime (dynamic) settings and the behavior they control |
| [docs/security.md](security.md) | Threat model, authentication and authorization, TLS, and network exposure |
| [docs/operations.md](operations.md) | Health checks, metrics, logs, shutdown, upgrades, and backups |
| [docs/testing.md](testing.md) | Test suites, running them against real databases, and coverage |

## Check error types

Import `isRpcError` from `temporal-typescript/errors`. `isRpcError(error, 14)`
narrows `error.code` to `14`. Pass several values to match any of them, or
just `error` to match the class.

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

`npm run test:databases` runs the end-to-end, split-role, cross-cluster, SQL, and store contract suites against PostgreSQL and MySQL. See [docs/testing.md](testing.md) for the connection settings. CI runs lint, both type checks, the build, and the unit and SQLite end-to-end tests on the minimum supported Node.js version and current 22 and 24 releases, with the coverage threshold and an `npm audit` of runtime dependencies on 24. The [Optional integrations workflow](../.github/workflows/integrations.yml) runs PostgreSQL and MySQL database checks on demand and runs Cassandra 5.0.9, Elasticsearch 9.6.0, OpenSearch 3.10.1, split-role deployment, and cross-cluster replication on a schedule or on demand. Dependabot opens weekly update pull requests for npm packages and GitHub Actions.

### Measure history cache reuse

A read after an append can start at the last cached event. The fixtures count
reads across writers, check eviction under the byte budget and compare
results with the cache disabled.

```sh
node --import tsx --test test/history-read-cache.test.ts
```
