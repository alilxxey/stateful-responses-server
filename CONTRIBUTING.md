# Contributing

## Prerequisites

- Go, matching the version in `go.mod`.
- A Postgres server for the integration and acceptance suites (see
  `migrations/` for the schema, applied with `make migrate-up`).
- Python and Node/npm on `PATH` for the acceptance suite: it bootstraps
  its own isolated virtualenv and `node_modules` on first run rather than
  assuming either is already installed globally.
- `golangci-lint` (the exact version pinned in `.github/workflows/ci.yml`'s
  `GOLANGCI_LINT_IMAGE`) for `make lint`.
- `helm` if you are changing `chart/`.

## Building and running

```sh
make build   # bin/stateful-responses-server
make run     # go run, for iterating without a build step
```

Both need at least `SRS_UPSTREAM_BASE_URL` set. See `README.md` for a
full walkthrough of running against a real backend, against
`cmd/fakeupstream`, and with or without Postgres.

## Tests

```sh
make test              # unit: no external dependencies, -race, always on
make test-integration  # store and client-contract tests against a real Postgres
make acceptance         # the built binary driven by the real OpenAI Python and Node SDKs
```

`test-integration` and `acceptance` both require `DATABASE_URL` (also used
as `TEST_DATABASE_URL`) to point at a migrated Postgres database:

```sh
export DATABASE_URL=postgres://user:pass@localhost:5432/stateful_responses?sslmode=disable
make migrate-up
make test-integration
make acceptance
```

A real Postgres, not a mock, is a deliberate choice throughout this
module: a mocked store only ever proves it agrees with what a test itself
expects, never that it agrees with what a real query actually returns
against real schema constraints. Every test that needs a database is
tagged `integration` or `acceptance` so the fast `make test` run stays
free of that dependency; a test file that needs Postgres but carries
neither tag is treated as a defect, since it either fails the fast job
for lack of a database or, worse, silently skips there and gives no
useful signal at all.

`make test-integration` and `make acceptance` do not pass without a
reachable, migrated database - if the environment cannot provide one, run
`make test` and `make lint` and say so in the pull request, rather than
skipping quietly.

## Code generation

`internal/store/sqlcgen` is generated from `queries/*.sql` and the
migrations by [sqlc](https://sqlc.dev/). After changing either:

```sh
make sqlc          # regenerate internal/store/sqlcgen
make sqlc-check    # fail if regenerating it would still produce a diff
```

Always run `make sqlc` and commit the regenerated files together with the
SQL change that produced them - `make sqlc-check` (and CI) reject a
mismatch, including a newly generated file that was never `git add`-ed.

Migrations live in `migrations/` and are applied with
[goose](https://github.com/pressly/goose):

```sh
make migrate-up
make migrate-down
```

## Style, linting, and formatting

```sh
make fmt    # gofmt -s -w .
make lint   # golangci-lint run ./...
```

A few conventions the linter and a couple of repository-specific checks
enforce beyond the ordinary Go defaults:

- **Comments explain why, not what.** A comment that only restates the
  line beneath it in English is dead weight; a comment earns its place by
  recording a constraint, a trade-off, or a fact that is not visible from
  the code alone.
- **No comment may cite the process that produced a change** - a task or
  ticket number, a review's own finding numbering, a "fix round", a
  before-and-after description of what the code used to do, or anything
  else that only makes sense to someone who was present for a specific
  piece of work. This repository ships as open source; a reader outside
  that work has no tracker, no review thread, and no prior version of the
  file to resolve such a reference against. `internal/repohygiene` scans
  every source comment in the module for exactly this and fails, naming
  the file, line, and matched pattern, if one slips in - run as part of
  the ordinary unit test suite, so it needs no separate invocation.
- **British spelling.** The codebase is written in British English
  throughout (`behaviour`, `serialise`, `colour`, ...); `.golangci.yml`'s
  `misspell` linter is configured for that locale, not US English.
- Test files may use table-driven style, subtests, and helpers freely; a
  handful of linters (`bodyclose`, `errcheck`, `gosec`, `noctx`) are
  relaxed for `_test.go` files specifically, since their failure modes
  there are rarely a real defect.

## Tests as the actual specification

Several packages in this module use mutation testing and property-based
testing rather than only example-based unit tests, because a test suite
that merely runs a happy path can stay green while the guarantee it
claims to protect has quietly stopped holding. When adding a test for a
non-trivial behaviour, prefer asserting the actual VALUE a guarantee
produces over asserting that something merely happened or that a JSON key
is present: a check that would pass identically for the correct behaviour
and for an empty or deleted implementation is not protecting anything.

## Scope

Two things worth knowing before proposing a fix in areas that look
unfinished:

- `/v1/conversations/*` and `POST /v1/responses/{id}/cancel` are
  deliberate `501` stubs for this milestone, not overlooked routes.
- Multimodal input (`input_image`, `input_file`) is out of scope for this
  milestone by design: the request and storage types are text-only end to
  end, not partially wired.

If you want to work on either, open an issue describing the approach
first - both touch the item model, the renderer, and the persisted schema
widely enough that an approach agreed in advance saves rework.

## Commits and pull requests

- Keep commits focused: one logical change per commit, with a message
  that says why the change was made, not a restatement of the diff.
- Add or update tests for any behaviour change; see "Tests as the actual
  specification" above for what kind of test actually protects a claim.
- Run `make test`, `make lint`, and, if you touched anything that needs a
  database, `make test-integration` before opening a pull request.
- If you changed `queries/*.sql` or a migration, include the regenerated
  `internal/store/sqlcgen` in the same commit.
