# Programmatic server

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](usage.md)

Use the package entry point to run a Temporal server inside a Node.js process. The returned handle owns the listeners, background processors, and persistence connections.

```js
import { startTemporalServer } from 'temporal-typescript';

const server = await startTemporalServer({
  config: {
    TEMPORAL_ADDRESS: '127.0.0.1:8233',
    TEMPORAL_HISTORY_ADDRESS: '127.0.0.1:8234',
    TEMPORAL_MATCHING_ADDRESS: '127.0.0.1:8235',
    TEMPORAL_ADMIN_ADDRESS: '127.0.0.1:8237',
    TEMPORAL_HTTP_PORT: '8243',
    TEMPORAL_HEALTH_PORT: '8260',
    TEMPORAL_METRICS_PORT: '9190',
    TEMPORAL_DATABASE: './test-history.sqlite',
    TEMPORAL_MATCHING_DATABASE: './test-matching.sqlite',
    TEMPORAL_VERSION_CHECK_DISABLED: 'true',
  },
});

try {
  // Connect a Temporal SDK client to 127.0.0.1:8233.
} finally {
  await server.close();
}
```

## Configuration

The optional `config` object supplies per-instance overrides using the setting names and string values documented in [configuration.md](configuration.md). The exported `TemporalServerConfig` type lists the supported overrides. Other settings use the host process environment. This includes process-wide gRPC security and authorization settings.

The server uses the usual CLI defaults for omitted settings. When running multiple instances, give each one distinct listener addresses and persistence locations. The Nexus callback base defaults to each instance's advertised cluster HTTP address and can be set with `TEMPORAL_NEXUS_CALLBACK_URL`.

Each instance can set `TEMPORAL_HISTORY_SHARD_LEASE_MS` and `TEMPORAL_MATCHING_HOST_LEASE_MS` as a number or string in milliseconds. Both default to `15000` and accept integers from `3000` upwards. Shorter leases let another process take ownership sooner after a crash and increase renewal frequency. The matching host setting applies to PostgreSQL, MySQL and Cassandra.

## Lifecycle

Importing the package leaves the process running as usual. Starting a server binds its configured network listeners and logs through the host's console. The API leaves process environment variables, console methods, and signal handlers unchanged.

Startup rejects if configuration or listener binding fails and releases resources already acquired. Call and await `close()` when finished. Repeated calls share the same promise. Shutdown can reject if a cleanup step fails or the configured shutdown deadline is exceeded.

The CLI installs its own process logging and signal handlers. Applications embedding the service own their process lifecycle and can call `close()` from their existing shutdown handling.
