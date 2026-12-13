// Preloaded with `node --import` to run the server as if it had been installed with `npm install --omit=optional`:
// every cloud SDK and cassandra-driver fail to resolve, exactly as a package missing from node_modules does.
import { register } from 'node:module';

register('./block-cloud-sdks-hooks.mjs', import.meta.url);
