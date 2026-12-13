import js from '@eslint/js';
import { defineConfig } from 'eslint/config';
import tseslint from 'typescript-eslint';

export default defineConfig(
  { ignores: ['dist/**', 'node_modules/**'] },
  {
    files: ['src/**/*.ts', 'test/**/*.ts', 'bench/**/*.ts'],
    extends: [js.configs.recommended, tseslint.configs.recommended],
    rules: {
      '@typescript-eslint/no-explicit-any': 'error',
      '@typescript-eslint/no-unused-vars': ['error', {
        argsIgnorePattern: '^_',
        caughtErrorsIgnorePattern: '^_',
        varsIgnorePattern: '^_',
      }],
    },
  },
  {
    // Type-aware rules for server code: every promise must be awaited, returned, or explicitly voided, and no
    // promise may be passed where a callback's result is ignored (an unhandled rejection crashes the process).
    files: ['src/**/*.ts'],
    languageOptions: { parserOptions: { projectService: true, tsconfigRootDir: import.meta.dirname } },
    rules: {
      '@typescript-eslint/no-floating-promises': 'error',
      '@typescript-eslint/no-misused-promises': 'error',
    },
  },
  {
    // Files that still use explicit `any`. Remove an entry once its file is clean; do not add globs here.
    files: [
      'src/history/admin-service.ts',
      'src/history/deployments/worker-deployment-records.ts',
      'src/history/deployments/worker-deployment-service.ts',
      'src/history/worker-deployment-version-lifecycle.ts',
      'src/history/workflow-versioning-search-attributes.ts',
      'test/chasm-activity-heartbeat.test.ts',
      'test/history-archival.test.ts',
      'test/history-schedules.test.ts',
      'test/history-time-skipping.test.ts',
      'test/history-workflow-rules.test.ts',
      'test/matching-rpc-delivery.test.ts',
      'test/support/in-process-service.ts',
      'test/support/server-process.ts',
      'test/transport-http-gateway-hardening.test.ts',
      'test/worker-controller-service.test.ts',
      'test/workflow-lifecycle.test.ts',
      'test/workflow-update-commit.test.ts',
    ],
    rules: {
      '@typescript-eslint/no-explicit-any': 'off',
    },
  },
);
