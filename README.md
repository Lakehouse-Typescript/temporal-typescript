# Temporal TypeScript — Durable workflow server for Node.js

Run a Temporal-compatible server with persistent workflow history and task delivery. Connect Temporal SDK clients and workers over gRPC. Start with SQLite and choose a shared store for multi-host deployments.

Node.js `^22.14.0 || >=23.6.0` · [`temporal-typescript` on npm](https://www.npmjs.com/package/temporal-typescript) · [Quick start](#quick-start) · [Features](https://github.com/Lakehouse-Typescript/temporal-typescript/blob/main/FEATURES.md) · [Storage and deployment guide](docs/usage.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

## Quick start

From a fresh directory, install and start the server.

```sh
npm install --global temporal-typescript
temporal
```

In a second terminal, check readiness.

```sh
curl --fail http://127.0.0.1:7260/healthz
```

When the response is `{"status":"SERVING"}`, point a Temporal SDK worker at `127.0.0.1:7233` in the `default` namespace. REST and Nexus HTTP requests use `127.0.0.1:7243`.

Press Ctrl+C to stop the service. Start it in the same directory to resume from `temporal.sqlite`. Run `temporal --help` for configuration options.

## Support matrix

The [backend and deployment matrix](docs/usage.md#support-matrix) covers SQLite, PostgreSQL, MySQL and Cassandra persistence, Elasticsearch and OpenSearch visibility, split roles and cross-cluster replication.

## Configure an embedded server

Use `startTemporalServer({ config })` to run the service inside a Node.js application. The [embedding guide](docs/embedding.md) covers startup and shutdown.

[Configuration](docs/configuration.md) · [Deployment](docs/deployment.md) · [Operations](docs/operations.md) · [Security](docs/security.md)
