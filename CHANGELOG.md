# Changelog

## 1.0.0 (unreleased)

The first stable release of the Temporal TypeScript service.

- Provides production-ready SQLite, PostgreSQL, MySQL 8.0, and Cassandra 5.0 persistence.
- Provides production-ready Elasticsearch 9.6 and OpenSearch 3.10 Visibility, multi-host service roles, and cross-cluster replication.
- Supports Temporal SDK clients and workers over gRPC, plus the documented REST/JSON and Nexus HTTP APIs.
- Requires Node.js 22 or newer and includes the `temporal-typescript` command-line entry point.
- Verifies relational databases in CI and runs live Cassandra, search Visibility, multi-host, and replication checks in the on-demand integration workflow.
