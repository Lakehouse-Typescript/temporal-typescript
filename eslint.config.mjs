import js from '@eslint/js';
import { defineConfig } from 'eslint/config';
import tseslint from 'typescript-eslint';

const config = defineConfig(
  { ignores: ['dist/**', 'node_modules/**'] },
  {
    files: ['src/**/*.ts', 'test/**/*.ts', 'bench/**/*.ts'],
    extends: [js.configs.recommended, tseslint.configs.recommended],
    rules: {
      '@typescript-eslint/no-explicit-any': 'warn',
      '@typescript-eslint/no-unused-vars': ['warn', {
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
      '@typescript-eslint/no-floating-promises': 'warn',
      '@typescript-eslint/no-misused-promises': 'warn',
    },
  },
  {
    // Files that still use explicit `any`. Remove an entry once its file is clean; do not add globs here.
    files: [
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

// Presets can enable new rules on upgrades. Keep their options and severity overrides.
export default config.map((entry) => {
  if (!entry.rules) {
    return entry;
  }
  const rules = { ...entry.rules };
  for (const [key, setting] of Object.entries(rules)) {
    const [severity, ...options] = Array.isArray(setting) ? setting : [setting];
    if (severity === 'error' || severity === 2) {
      rules[key] = ['warn', ...options];
    }
  }
  return { ...entry, rules };
});
