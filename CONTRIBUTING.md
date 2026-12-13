# Contributing

## Before you open a change

```sh
npm ci
npm run check            # lint, both type checks, and the test suite
```

If the change touches persistence, also run the database suites (see [docs/testing.md](docs/testing.md)):

```sh
TEMPORAL_TEST_POSTGRES_URL=... TEMPORAL_TEST_MYSQL_URL=... npm run test:databases
```

## Expectations

- **Every bug fix comes with a test that fails without the fix.** Revert the fix locally and watch the test fail before you commit. For races, use the in-process harness in `test/support/in-process-service.ts` to force the interleaving instead of relying on timing.
- **Behavior visible to SDKs must match Temporal.** Where it intentionally differs, document the difference in the README's *Known differences from Temporal* section.
- **One transaction per state change.** History events, workflow state, and the tasks they create are committed together; never write them in separate store calls.
- **No silent failures.** Background work logs failures with enough context to find the workflow (namespace, workflow ID, run ID, event ID) and leaves the task to be retried; it does not swallow errors.
- **Configuration is validated at startup.** A malformed environment variable stops the server with a message naming the variable; it is never silently replaced by a default.
- **New settings are documented** in [docs/configuration.md](docs/configuration.md) or [docs/dynamic-config.md](docs/dynamic-config.md) in the same change.

## Reporting security issues

Do not open a public issue for a vulnerability. Report it privately to the maintainers; see [docs/security.md](docs/security.md) for the threat model the server is designed against.
