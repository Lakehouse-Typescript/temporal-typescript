# Temporal TypeScript features

[Project overview](README.md) · [Quick start](README.md#quick-start) · [CLI](README.md#command-line) · [Guide](docs/usage.md)

## Run workflows

- Connect Temporal SDK clients and workers over gRPC or embed a server with `startTemporalServer`.
- Keep workflow history and deliver tasks across restarts, including durable timers, activities and signals.
- Retry a signal with its original request ID and follow the same run through paged history. Pass a forward page token with `CLOSE_EVENT` to read the terminal result after that cursor. Paged archives fetch the opening context and final result directly.

## Choose storage and search

- Use SQLite for a single process or store workflow state in PostgreSQL, MySQL or Cassandra.
- Search workflow executions through Elasticsearch or OpenSearch visibility backends.

## Distribute the service

- Deploy API, History, Matching and Worker roles on separate hosts.
- Replicate namespaces and workflows across clusters and switch the active cluster during failover.

[Quick start](README.md#quick-start) · [Configure an embedded server](README.md#configure-an-embedded-server) · [Deployment](docs/deployment.md) · [Operations](docs/operations.md)
