# Corvella Pay — Disputes & Chargebacks Analytics

An end-to-end analytics engineering project on **Databricks** and **dbt**, built around a realistic fintech problem: managing card payment disputes (chargebacks) at a payment facilitator.

Corvella Pay is a fictional US payment facilitator serving about 40,000 small and mid-sized merchants. All company data is synthetic, generated with PySpark to reproduce the behavior of real payment sources: late-arriving disputes, status changes over months, and merchants whose attributes change over time.

## The business problem

Disputes cost Corvella Pay money and put its relationship with its acquiring bank at risk:

- The portfolio dispute rate rose from 0.31% to 0.46% in a year, close to Visa's 0.50% line for an acquirer's portfolio. The acquirer has asked for an action plan.
- About 18% of disputes are lost because the response deadline passes before evidence is submitted.
- Risky merchants are found weeks late, in a monthly spreadsheet.
- Unrecovered dispute losses reached $1.9 million last year.
- Risk, Finance and Disputes Operations each report a different dispute rate.

The root cause is data: dispute information is scattered across systems, arrives late, overwrites its own history and has no single metric definitions.

## What the solution delivers

| Consumer | Delivers | Freshness |
| --- | --- | --- |
| Disputes Operations | Work queue of open disputes, sorted by deadline and amount | Hourly, business hours |
| Risk | Dispute rates per merchant and portfolio, watch list, reserve coverage | Daily |
| Finance and leadership | Dispute losses, open exposure, cohort dispute rates, acquirer report | Daily and month-end |
| Everyone | Governed metrics and a Genie space for plain-language questions | Same as the tables |

## Architecture

```mermaid
---
title: Data is generated once, then replayed as if the sources sent it live
---
flowchart LR
    gen["<b>Generator</b><br/>PySpark: full history, once"] --> hist["<b>Source history</b><br/>volume: all data<br/>+ arrival times"]
    hist --> replay["<b>Replay job</b><br/>releases one day<br/>or hour per run"]
    replay -- copies new arrivals --> inbox["<b>Inbox</b><br/>volume: files<br/>as sources send"]
    inbox --> bronze["<b>Bronze</b><br/>raw, append-only<br/>PySpark ingest"]
    bronze --> silver["<b>Silver</b><br/>clean, linked<br/>dbt models"]
    silver --> gold["<b>Gold</b><br/>dimensional model<br/>+ metrics"]
    gold --> consumption["<b>Consumption</b><br/>dashboards,<br/>queue, Genie"]
```

- **Medallion architecture** in Unity Catalog, one catalog per environment (`corvella_dev`, `corvella_prod`, see [ADR-009](docs/architecture/decisions/adr-009-catalog-per-environment.md)), each with schemas `landing`, `bronze`, `silver` and `gold`.
- **Generate once, replay by arrival time:** the full history is generated once, then released into the inbox day by day (or hour by hour), so the pipeline receives data the way it would from real source systems.
- **Bronze** is append-only, loaded incrementally by Auto Loader with an `availableNow` trigger.
- **Silver and gold** are dbt models executed on a Databricks SQL warehouse. Gold is a dimensional model: payment facts, a dispute accumulating snapshot, a type 2 merchant dimension and daily snapshots.
- **Three jobs:** source simulator, ingestion (one task per source) and transformation (dbt), so a failing source never blocks the others.
- **Batch, not streaming:** no decision needs data fresher than one hour.

## Key decisions

| ADR | Decision |
| --- | --- |
| [001](docs/architecture/decisions/adr-001-medallion-unity-catalog.md) | Medallion architecture on Databricks, governed by Unity Catalog |
| [002](docs/architecture/decisions/adr-002-generate-once-replay.md) | Generate source data once, replay it by arrival time |
| [003](docs/architecture/decisions/adr-003-landing-uc-volume.md) | Landing in a Unity Catalog volume |
| [004](docs/architecture/decisions/adr-004-bronze-append-only.md) | Bronze append-only, loaded by Auto Loader (`availableNow`) |
| [005](docs/architecture/decisions/adr-005-dbt-silver-gold.md) | Silver and gold built with dbt, executed by Databricks |
| [006](docs/architecture/decisions/adr-006-batch-processing.md) | Batch processing, no streaming |
| [007](docs/architecture/decisions/adr-007-merchant-scd2-from-versions.md) | Merchant type 2 history built from preserved versions, not dbt snapshots |
| [008](docs/architecture/decisions/adr-008-jobs-as-code-asset-bundles.md) | Jobs defined as code with Databricks Asset Bundles |
| [009](docs/architecture/decisions/adr-009-catalog-per-environment.md) | One catalog per environment, deployed as bundle targets |
| [010](docs/architecture/decisions/adr-010-service-principals.md) | Automation and prod jobs run as service principals |
| [011](docs/architecture/decisions/adr-011-single-repository.md) | One repository for pipeline code and dbt |
| [012](docs/architecture/decisions/adr-012-type-checker.md) | mypy checks the types of the Python code, in strict mode, on src/ only |

## Tech stack

Databricks Free Edition (serverless compute, Unity Catalog, Jobs, AI/BI dashboards, Genie) · PySpark · dbt Core with dbt-databricks · GitHub Actions · ruff · mypy · sqlfluff · pytest

| Tool | Version | Where it is set |
| --- | --- | --- |
| Python | 3.12 (same as Databricks serverless jobs) | `.python-version` |
| dbt Core | 1.12 | Installed with dbt-databricks |
| dbt-databricks | 1.13.0 | `pyproject.toml` (`dbt` group) |
| ruff | 0.17.3 | `pyproject.toml` (`dev` group) |
| mypy | 2.4.1, type checker, strict on `src/` | `pyproject.toml` (`dev` group, with `types-python-dateutil`); settings in `[tool.mypy]` |
| pytest | 9.2.0 | `pyproject.toml` (`dev` group) |
| pytest-cov | 7.1.0, test coverage report | `pyproject.toml` (`dev` group); options in `[tool.pytest.ini_options]` and `[tool.coverage.report]` |
| PySpark | 4.3.0 (same Spark as serverless environment version 6), for the generator's unit tests | `pyproject.toml` (`dev` group) |
| Java | 17 (same JDK as serverless environment version 6), needed by local PySpark | Installed separately (see How to run) |
| sqlfluff | 4.4.0 | `pyproject.toml` (`dev` group); rules in `dbt/.sqlfluff` |
| Databricks CLI | 1.22.1 | Installed separately (see How to run) |

## How to run

Prerequisites:

- [uv](https://docs.astral.sh/uv/), used to create the Python environment. The project uses Python 3.12, the version Databricks serverless jobs run; uv downloads it if it is missing, without changing the system Python.
- Java 17, used by PySpark to run the generator's unit tests locally. On Ubuntu: `sudo apt install openjdk-17-jre-headless`. If another Java version is the default, set `JAVA_HOME` to the Java 17 folder (for example `/usr/lib/jvm/java-17-openjdk-amd64`) before running pytest.
- [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/install), used to deploy the jobs defined in `databricks.yml` and `resources/` (Databricks Asset Bundles).

1. Create the virtual environment and install the project with its tools (dbt, ruff, mypy, pytest); versions are pinned in `pyproject.toml` and locked in `uv.lock`:

    ```bash
    uv sync
    source .venv/bin/activate
    ```

2. Copy `.env.example` to `.env` and fill in your Databricks workspace host, SQL warehouse HTTP path and personal access token. `.env` is ignored by Git and must never be committed.

    ```bash
    cp .env.example .env
    ```

3. Load the variables into your shell, then run dbt from the `dbt/` folder, where the project and its `profiles.yml` live. dbt does not read `.env` by itself, so the variables must be exported before running any dbt command:

    ```bash
    set -a; source .env; set +a   # export everything in .env
    cd dbt
    dbt deps    # install dbt packages
    dbt debug   # check the connection to the SQL warehouse
    ```

4. Once per workspace, an admin creates the `corvella_dev` and `corvella_prod` catalogs with [`setup/catalogs.sql`](setup/catalogs.sql), in the SQL editor (replace `<admin user>` with your login first). Bundles can't create catalogs in Free Edition; see the [environments plan](docs/architecture/environments_and_cicd.md).

5. Deploy and run the jobs with the Databricks CLI, from the repository root, in the same shell (the CLI reads the same variables from `.env`). The `dev` target deploys to `corvella_dev` and prefixes every job with `[dev]`; its schedules stay paused:

    ```bash
    databricks bundle validate                   # check the bundle files
    databricks bundle deploy -t dev              # upload the code and create or update the jobs
    databricks bundle run -t dev dbt_smoke_test  # run a job
    ```

### Checks

Lint, type check and unit tests run locally without Databricks (CI runs the same commands). sqlfluff checks the dbt models' SQL style; `sqlfluff fix` corrects most issues automatically:

```bash
uv run ruff check .          # lint
uv run ruff format --check . # formatting
uv run mypy                  # types of src/, strict
uv run sqlfluff lint dbt      # SQL style of the dbt models
uv run pytest --ignore=tests/generator/business_rules --cov-report=  # unit tests, part 1
uv run pytest tests/generator/business_rules --cov-append            # part 2, with the coverage report
```

The unit tests run in two pytest processes, each with its own Spark session. In one process, Spark keeps the large plans of the business rules tests in memory until the whole suite runs out of its 2 GB (task 25, decision F). The second command adds its coverage to the first one's and prints the report for both. `uv run pytest <folder or file>` still runs any part of the tests alone.

pytest prints the coverage of `src/corvella`: the share of lines the tests ran, and the line numbers no test reached. There is no minimum percentage. In PySpark, one line can hold several cases (for example `F.when(...).otherwise(...)`), and coverage counts the line as covered once it runs, even if the test data reaches only one case. So the report finds untested code, and each generation rule still needs test rows for every one of its cases.

**Rule coverage.** Each component's spec numbers its rules (`SRC-6.4`), and every test names the rules it checks in its docstring (pytest) or description (dbt). This command lists, for one prefix, the rules no test mentions, then the IDs that tests mention but no spec defines (typos or removed rules). A component is finished when both lists are empty:

```bash
export LC_ALL=C PREFIX=SRC   # C collation, so sort and comm agree; one prefix per component
defined()    { grep -ohE "\*\*${PREFIX}-[0-9A-Z]+\.[0-9]+" docs/components/*/spec.md | tr -d '*' | sort -u; }
referenced() { grep -rhoE "${PREFIX}-[0-9A-Z]+\.[0-9]+" tests dbt --include='*.py' --include='*.yml' \
                 --exclude-dir=dbt_packages --exclude-dir=target | sort -u; }
echo "Untested rules:"; comm -23 <(defined) <(referenced)
echo "Unknown IDs:";    comm -13 <(defined) <(referenced)
```

It checks that a test mentions each rule, not that the test passes (pytest and dbt do that), and an ID in a comment also counts, so reviews still check that each test really covers its rule.

## Project status

Done:

- [x] Business context and requirements
- [x] Solution design and architecture decisions
- [x] Smoke test for the dbt task in a Databricks Job
- [x] Databricks Asset Bundles: smoke test job deployed and run from the bundle
- [x] Repository, environments (dev and prod) and CI/CD with Asset Bundles ([plan](docs/architecture/environments_and_cicd.md)): pull requests run lint, tests, bundle validation and `dbt build` on `corvella_dev`; merges to the protected `main` deploy `prod`

Next:

- [ ] Source data generation: detailed spec and generator
- [ ] Schema for each layer and the gold dimensional model
- [ ] Semantic layer and metric definitions
- [ ] Ingestion and dbt models, with data quality tests and contracts
- [ ] Governance and security: permissions, masks, row filters
- [ ] Consumption: work queue, Risk dashboard, Genie space
- [ ] Data monitoring
- [ ] Documentation and portfolio packaging

## Documentation

The docs are grouped by what you need from them: why the project exists, how the whole solution fits together, and what each component must do and how it is being built.

**Why:**

- [Business context](docs/business_context.md) — company, payment lifecycle, dispute process, business questions, metrics, requirements and constraints.

**How the solution fits together** ([docs/architecture/](docs/architecture)):

- [Solution design](docs/architecture/solution_design.md) — architecture, layers, source data, Unity Catalog layout, processing and orchestration.
- [Environments and CI/CD](docs/architecture/environments_and_cicd.md) — dev and prod targets, identities and secrets, CI and CD workflows, repository rules and implementation steps.
- [Architecture decision records](docs/architecture/decisions) — one file per architecture decision (ADR-001 to ADR-012).

**Components** ([docs/components/](docs/components)): each component has a spec (what it must do, with numbered rules) and a plan (how it is built, step by step, and its progress).

- Source data: [spec](docs/components/source_data/spec.md) — the files, columns, arrival times and generation rules of each synthetic source; [plan](docs/components/source_data/plan.md) — the generator's code layout and build tasks, each with its own file in `tasks/`.
