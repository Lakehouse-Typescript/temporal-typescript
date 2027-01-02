# Temporal TypeScript - Host a durable workflow server in Node.js

Run a Temporal-compatible server in Node.js. Your SDK clients start workflows and workers pick up tasks over gRPC. The server saves workflow history in SQLite locally or in a shared database across hosts.

Node.js `^22.14.0 || >=23.6.0` · [`temporal-typescript` on npm](https://www.npmjs.com/package/temporal-typescript) · [Quick start](#quick-start) · [Install from source](#install-from-source) · [CLI](#command-line) · [Features](https://github.com/Lakehouse-Typescript/temporal-typescript/blob/main/FEATURES.md) · [Storage and deployment guide](docs/usage.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

## Quick start

Start a local server for [your first workflow](#run-your-first-workflow). Install the CLI, then run `temporal` in a fresh directory. The server creates `temporal.sqlite` there to keep your workflow history.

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

## Run your first workflow

Keep the server running. In your application directory install the SDK packages.

```sh
npm install @temporalio/client @temporalio/worker @temporalio/workflow
```

Save the workflow as `workflows.cjs`.

```js
exports.greet = async name => 'Hello, ' + name;
```

Save the worker and client as `run.cjs`. Run `node run.cjs` to print `Hello, Ada`. The worker stops when the workflow finishes.

```js
const { Worker } = require('@temporalio/worker');
const { Client, Connection } = require('@temporalio/client');

async function main() {
  const taskQueue = 'hello';
  const worker = await Worker.create({ workflowsPath: require.resolve('./workflows.cjs'), taskQueue });
  const connection = await Connection.connect();
  try {
    const client = new Client({ connection });
    const result = await worker.runUntil(() => client.workflow.execute('greet', {
      taskQueue, workflowId: crypto.randomUUID(), args: ['Ada'],
    }));
    console.log(result);
  } finally {
    await connection.close();
  }
}
main().catch(error => { console.error(error); process.exitCode = 1; });
```

## Run two embedded servers

Each instance uses its own SQLite database and loopback ports. The service role selects which listeners start. These are the default ports.

| Listener | Setting | Port |
| --- | --- | --- |
| SDK frontend | TEMPORAL_ADDRESS | 7233 |
| History | TEMPORAL_HISTORY_ADDRESS | 7234 |
| Matching | TEMPORAL_MATCHING_ADDRESS | 7235 |
| Internal history API | TEMPORAL_HISTORY_SERVICE_ADDRESS | 7236 |
| Admin | TEMPORAL_ADMIN_ADDRESS | 7237 |
| REST and Nexus | TEMPORAL_HTTP_PORT | 7243 |
| Service health | TEMPORAL_HEALTH_PORT | 7260 |
| Matching role health | TEMPORAL_MATCHING_HEALTH_PORT | 7261 |
| Prometheus | TEMPORAL_METRICS_PORT | 9090 |

Install `temporal-typescript` locally and save this example as `servers.mjs`.

```js
import { startTemporalServer } from 'temporal-typescript';

function config(base) {
  const address = n => '127.0.0.1:' + (base + n);
  return {
    TEMPORAL_DATABASE: `./history-${base}.sqlite`,
    TEMPORAL_ADDRESS: address(0),
    TEMPORAL_HISTORY_ADDRESS: address(1),
    TEMPORAL_MATCHING_ADDRESS: address(2),
    TEMPORAL_HISTORY_SERVICE_ADDRESS: address(3),
    TEMPORAL_ADMIN_ADDRESS: address(4),
    TEMPORAL_HTTP_PORT: base + 5,
    TEMPORAL_HEALTH_PORT: base + 6,
    TEMPORAL_MATCHING_HEALTH_PORT: base + 7,
    TEMPORAL_METRICS_PORT: base + 8,
  };
}

const servers = [];
try {
  for (const base of [8100, 8200]) servers.push(await startTemporalServer({ config: config(base) }));
  await new Promise(resolve => process.once('SIGINT', resolve));
} finally {
  await Promise.all(servers.map(server => server.close()));
}
```

## Support matrix

The [deployment matrix](docs/usage.md#support-matrix) lists persistence options for SQLite, PostgreSQL, MySQL and Cassandra. It also covers Elasticsearch and OpenSearch visibility, running server roles on separate hosts and cross-cluster replication.

## Configure an embedded server

Use `startTemporalServer({ config })` to run the service inside a Node.js application. The [embedding guide](docs/embedding.md) covers startup and shutdown.

## Command line

Run `temporal --help` to see available options. Run `temporal --version` to check the installed version.

Set `TEMPORAL_ADDRESS` to choose the listener. When you change the port, use the same address for the worker and client so both reach the workflow history you started with.

[Configuration](docs/configuration.md) · [Deployment](docs/deployment.md) · [Operations](docs/operations.md) · [Security](docs/security.md)

## Install from source

### Run the local CLI

After `npm install` and `npm run build` in the repository root, use these commands to see the options and version for `temporal`.

```sh
npm run --silent cli -- --help
npm run --silent cli -- --version
```

### Test the npm archive

Pack the checkout and install the archive in a temporary project. The final command prints the version of `temporal` from that project.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
"$app/node_modules/.bin/temporal" --version
```
