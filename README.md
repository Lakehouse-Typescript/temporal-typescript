# Temporal TypeScript

Run a Temporal-compatible server in Node.js. Your SDK clients start workflows and workers pick up tasks over gRPC. The server saves workflow history in SQLite locally or in a shared database across hosts.

Node.js `^22.14.0 || >=23.6.0` · [`temporal-typescript` on npm](https://www.npmjs.com/package/temporal-typescript) · [Quick start](#quick-start) · [Install from source](#install-from-source) · [CLI](#command-line) · [Features](https://github.com/Lakehouse-Typescript/temporal-typescript/blob/main/FEATURES.md) · [Storage and deployment guide](docs/usage.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

## Quick start

Install the CLI, then run `temporal` in a fresh directory. The server creates `temporal.sqlite` there to keep your workflow history.

```sh
npm install --global temporal-typescript
temporal
```

In a second terminal, check that the server is ready.

```sh
curl --fail http://127.0.0.1:7260/healthz
```

When the health check returns `{"status":"SERVING"}`, connect your client or worker.

| Connection | Local address |
| --- | --- |
| Temporal SDK over gRPC | `127.0.0.1:7233` in the `default` namespace |
| REST and Nexus over HTTP | `127.0.0.1:7243` |

Press Ctrl+C in the first terminal to stop the service. Run `temporal` in the same directory to pick up the saved history. Use `temporal --help` for configuration options.

## Support matrix

The [deployment matrix](docs/usage.md#support-matrix) lists persistence options for SQLite, PostgreSQL, MySQL and Cassandra. It also covers Elasticsearch and OpenSearch visibility, running server roles on separate hosts and cross-cluster replication.

## Configure an embedded server

Use `startTemporalServer({ config })` to run the service inside a Node.js application. The [embedding guide](docs/embedding.md) covers startup and shutdown.

## Command line

Use `temporal --help` for options and `temporal --version` to check the installed version.

Set `TEMPORAL_ADDRESS` to choose the listener. When you change the port, use the same address for the worker and client so both reach the workflow history you started with.

[Configuration](docs/configuration.md) · [Deployment](docs/deployment.md) · [Operations](docs/operations.md) · [Security](docs/security.md)

## Install from source

From the repository root, install this checkout in a temporary project. The last command prints the version of the installed `temporal` CLI.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
"$app/node_modules/.bin/temporal" --version
```
