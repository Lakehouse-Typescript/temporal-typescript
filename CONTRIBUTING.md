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

- **Cover every bug fix with a regression test.** Before committing, verify locally that the test reproduces the bug on the previous code and passes with the fix. For races, use the in-process harness in `test/support/in-process-service.ts` to force the interleaving instead of relying on timing.
- **Behavior visible to SDKs must match Temporal.** Where it intentionally differs, document the behavior in the README’s [support matrix](README.md#support-matrix).
- **One transaction per state change.** Commit history events, workflow state, and the tasks they create together in one store call.
- **Make retries traceable.** Log each background error with the namespace, workflow ID, run ID and event ID. Leave the task available for retry.
- **Configuration is validated at startup.** Apply defaults to omitted variables only. Stop startup with a message naming each malformed variable.
- **New settings are documented** in [docs/configuration.md](docs/configuration.md) or [docs/dynamic-config.md](docs/dynamic-config.md) in the same change.

## Reporting security issues

Report vulnerabilities exclusively through a private message to the maintainers. Keep the details private. See [the security guide](docs/security.md) for the server’s threat model.
