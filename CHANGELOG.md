# Changelog

## 0.3.0 — 2026-12-22

- Adds embedded server support and expands workflow updates, schedules, and matching behavior.
- Improves FIFO fairness, task queue handling, and shard lease recovery across persistence backends.
- Strengthens Nexus delivery, workflow lifecycle, and SDK interoperability.

## 0.2.0

- Expanded workflow scheduling, callback handling, Nexus delivery, and workflow update processing.
- Improved activity retries and timeouts, workflow signals, task completion, and history pagination.
- Strengthened persistence and visibility behavior across SQLite, PostgreSQL, MySQL, Cassandra, Elasticsearch, and OpenSearch.
- Reduced PostgreSQL history lease writes while retaining ownership checks on every transaction.
- Simplified SQLite FIFO selection while preserving durable fairness state across configuration changes.
- Preserved priority and FIFO order across Matching candidate pages when fairness is off.
- Rotated bounded fairness probes across keys and tasks so eligible work remains visible behind large backlogs.
- Preserved weighted service for continuously backlogged fairness keys.
- Reused verified History shard ranges during Workflow Update recovery.
- Added Temporal SDK interoperability checks and expanded database, multi-host, schedule, and workflow regression coverage.
- Added dynamic configuration guidance and updated the architecture, deployment, and testing documentation.
- Requires Node.js 22.14 or newer on 22.x, or 23.6 or newer.
