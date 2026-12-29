# AGENTS.md

## Project Overview

Monorepo managing **Prefect 3** data pipelines for Rio de Janeiro (SMTR). Combines Prefect flows (`pipelines/`), dbt models (`queries/`), and **uv workspaces** for dependency management. Targets BigQuery on GCP.

## Quick Reference

```bash
# Setup
uv sync --all-packages && source .venv/bin/activate

# Run a pipeline locally
uv run --package <pipeline_name> -- prefect flow-run execute

# Lint & format
ruff check --fix . && ruff format .
pre-commit run --all-files

# New pipeline (interactive)
uvx cookiecutter templates --output-dir=pipelines

# dbt (from queries/ — use ../.venv/bin/dbt, never a global `dbt` (may be Fusion);
# pass --profiles-dir ./dev when running locally)
../.venv/bin/dbt deps
../.venv/bin/dbt build --selector <name> --profiles-dir ./dev
../.venv/bin/dbt compile --select <model> --profiles-dir ./dev  # debug SQL
../.venv/bin/dbt parse --profiles-dir ./dev                     # check for errors
sqlfmt <file>.sql                                  # ALWAYS after editing SQL
```

## Architecture

```
pipelines/
  common/              # Shared: capture/treatment base flows, utils, constants
  <type>__<name>/      # Individual pipelines
    flow.py, constants.py, prefect.yaml, Dockerfile, pyproject.toml

templates/             # Cookiecutter templates for new pipelines (repo root)
queries/               # dbt project — read queries/AGENTS.md before editing anything here
```

### Pipeline Types

- **Capture** (`capture__*`): Ingests data via `create_capture_flows_default_tasks()`
- **Treatment** (`treatment__*`): Runs dbt via `create_materialization_flows_default_tasks()`
- **Integration** (`integration__*`): Custom workflows combining both
- **Control** (`control__*`): Operational flows (Redis keys, freshness checks, capture verification)
- **Maintenance** (`maintenance__*`): Infra housekeeping (DB retention, janitor)
- **Quality check** (`quality_check__*`): Data quality validations
- **Test** (`test__*`): Ad-hoc connectivity/infra test flows

### Naming

- Directory: `<flow_type>__<name>` (e.g., `capture__jae_auxiliar`)
- Deployment: `rj-<type>--<name>--<env>` (e.g., `rj-capture--jae_auxiliar--prod`)

## Key Patterns

- **Flow decorator**: Import `flow` from `pipelines.common.utils.prefect`, NOT from `prefect` — it applies `DEFAULT_FLOW_TIMEOUT` (3600s); override with `timeout_seconds=`
- **Environment**: Auto-detected from deployment name (`get_run_env` in `pipelines/common/tasks.py`): `--prod` → `prod`, anything else (including `--staging`) → `dev`; defaults to `dev` locally
- **Credentials**: `pipelines.common.utils.env.inject_bd_credentials()` (called by the base tasks in `common/`)
- **Secrets**: `pipelines.common.utils.secret.get_env_secret()` — reads from the Kubernetes Secret mounted via `secretName` in `prefect.yaml` (`prefect-jobs-secrets` prod / `prefect-jobs-secrets-staging` staging)
- **Logging**: Use `print()` with `@flow(log_prints=True)` — no `log()` calls
- **Constants**: Plain variables, no `Enum` — no `.value` access
- **Imports**: Always at top of file, never inside functions
- **No `__init__.py`** in individual pipelines — only in `common/`
- **Docstrings**: Only at file level in `flow.py`, never on the flow function

## Environment

- **Python 3.13** | **Prefect 3.7.1** | **dbt-bigquery 1.10.1**
- **Formatter**: Ruff (Python), sqlfmt (SQL)
- **Branches**: `staging/*` and `devops/*` → staging deploy, `master` → prod deploy
- **Work pools**: `smtr-pool` (general)
- **Validation**: `ruff check`, `dbt parse` / `dbt build` (dbt), `uv run pytest` for the Python unit tests in the root `tests/` folder, when present (`queries/tests/` holds dbt tests, not pytest)

## Code Style

- Ruff handles linting + formatting (replaces black/isort/flake8)
- Run `sqlfmt` on every dbt SQL model you edit, so formatting never lands in diffs

### Clean code

Adapted from [Clean Code para Agentes de IA](https://akitaonrails.com/2026/04/20/clean-code-para-agentes-de-ia/). Where a rule below conflicts with **Key Patterns**, Key Patterns win.

**Functions and files**
- Keep functions short (4–20 lines) with a single responsibility; split a task that fetches, transforms and loads into one task per step
- Keep files under ~500 lines; move shared logic to `pipelines/common/` instead of copying it between pipelines
- Use early returns and avoid nesting deeper than 2 levels
- Use specific, unique names (`parse_gtfs_calendar`, not `process_data`, `handler` or `Manager`); a good name returns few grep hits
- Add type hints to function signatures
- Do not duplicate logic: a second copy is a signal to extract a helper; do not abstract before the second use

**Comments**
- Keep existing comments when refactoring, unless they became false
- Comment WHY, never WHAT; reference the issue/PR number when a line exists because of a specific bug or constraint
- Docstrings on public helpers in `common/`; none on flow functions (see **Docstrings**)

**Errors**
- Raise exceptions whose message includes the offending value and the expected shape (`f"Invalid date_range_start: {value!r}, expected YYYY-MM-DD"`)
- Do not add retries, fallbacks, circuit breakers or rate limiting unless asked

**Dependencies**
- Pass dependencies (clients, paths, constants) as parameters instead of reading globals or building clients inside helpers
- Wrap third-party libraries used in several pipelines (GCP, Redis, HTTP clients) behind a helper in `common/utils/`

**Tests**
- Validate every change with the commands in **Validation** before declaring it done
- When a change adds or alters logic that could break silently (parsing, date ranges, dedup, shared code in `pipelines/common/`), suggest the tests that would cover it and what each would check; write them only after the user agrees
- Tests you write follow F.I.R.S.T.: **F**ast (milliseconds, no network), **I**ndependent (no shared state or required order), **R**epeatable (same result anywhere; fake clock and I/O), **S**elf-validating (plain pass/fail assertions, no reading logs), **T**imely (written with the code, not after)
- Mock external I/O (BigQuery, GCS, Redis, APIs) with named fake classes instead of inline stubs

**Scope**
- Make the change that was asked; do not refactor unrelated code in the same diff
- Ask before adding config knobs, parameters, secrets or heuristics that were not requested

## References

- [Prefect 3 Docs](https://docs.prefect.io/v3/) | [dbt Docs](https://docs.getdbt.com/) | [uv Docs](https://github.com/astral-sh/uv)
