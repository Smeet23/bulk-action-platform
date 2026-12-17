# Contributing

How changes get into this repository. The short version: **every change goes
through a pull request, every bug fix starts with a failing test, and `main`
is always green.**

## Branches

Branch from `main`, one concern per branch:

| Prefix   | For                                   | Example                    |
|----------|---------------------------------------|----------------------------|
| `feat/`  | new behaviour                         | `feat/bulk-delete-action`  |
| `fix/`   | bug fixes                             | `fix/stuck-plan-jobs`      |
| `perf/`  | performance and scalability           | `perf/batch-wakeups`       |
| `test/`  | tests only                            | `test/load-benchmark`      |
| `docs/`  | documentation only                    | `docs/architecture`        |
| `ci/`    | pipelines and automation              | `ci/postgres-service`      |
| `chore/` | tooling, config, dependencies         | `chore/ruff-config`        |

## Commits

[Conventional Commits](https://www.conventionalcommits.org/): `type: summary`
in the imperative, under ~72 characters, with a body that explains *why* when
the change is not obvious.

```
fix: reject empty filters instead of matching every record

An empty filter compiled to WHERE TRUE, so a malformed request updated the
whole account. Targeting everything now requires an explicit {"all": true}.
```

Types: `feat`, `fix`, `perf`, `refactor`, `test`, `docs`, `ci`, `chore`.

Keep commits small and self-contained: one concern each, so a reviewer can
read the history as a sequence of decisions.

## Bug fixes are test-first

1. Write a test that reproduces the bug and **fails**. Commit it on its own
   (`test: ...`).
2. Fix the bug so the test passes (`fix: ...`).

This proves the test actually detects the problem, and leaves the reasoning
visible in the history.

## Before pushing

```bash
make check   # lint, format check, type check, full test suite
```

The test suite runs against real Postgres and Redis (`docker compose up -d
postgres redis`). Do not mock the database or the queue for behaviour that
depends on them: transactions, locking and job delivery are where the bugs are.

## Pull requests

- Fill in the template: **Problem / Approach / Tests / Trade-offs**.
- Record review findings, known limitations and follow-ups in the description.
- CI must be green. `main` is protected: no direct pushes, no force pushes.
- Merge with **rebase-merge** (never squash) so the test-then-fix commits
  survive in `main`'s history.

## Extending the platform

New bulk actions and new entities are plug-ins, not engine changes:

- **Action**: implement `BulkActionHandler` (`validate_payload`,
  `process_batch`) in `app/core/actions/` and register it in
  `app/core/registry.py`.
- **Entity**: add an `EntityDefinition` (table, updatable-field model,
  filterable fields) in `app/core/entities/` and register it.

A PR that adds an action or entity should not need to touch the planner,
batch runner, queues or API routes. If it does, that is a design smell worth
calling out in the PR.
