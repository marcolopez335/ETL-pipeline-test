# AMMM Jira ETL Pipeline

A production ETL pipeline that extracts Jira backlog data from a Tibco database via ODBC, transforms it with [Polars](https://pola.rs/), and exports to Tableau Hyper files for reporting and analytics.

---

## Table of Contents

- [Project Structure](#project-structure)
- [Setup](#setup)
- [Configuration](#configuration)
- [Usage](#usage)
- [Pipelines](#pipelines)
- [Interactive SQL Query Mode](#interactive-sql-query-mode)
- [Synthetic Snapshots](#synthetic-snapshots)
- [Architecture](#architecture)
- [Features](#features)

---

## Project Structure

```
ETL-pipeline-test/
├── main.py                              # CLI entry point
├── config.yaml                          # Configuration (database, Tableau, paths)
├── requirements.txt                     # Python dependencies
├── conversion/
│   ├── shared.py                        # Shared utilities (query, cache, export, snapshots)
│   ├── console.py                       # Rich console output (progress, tables)
│   ├── stories_table.py                 # Stories pipeline
│   └── epics_table.py                   # Epics pipeline + ACRP + sprint range
├── sql_shell/                           # Standalone interactive SQL shell (reusable)
│   ├── __init__.py
│   ├── __main__.py                      # CLI: python -m sql_shell data.parquet
│   ├── shell.py                         # REPL loop, command parsing
│   └── display.py                       # Rich table rendering
├── sql/                                 # SQL query files (CTE hierarchy)
├── schemas/                             # Column dtype definitions
├── cache/                               # Parquet history caches (auto-generated)
├── output/                              # Hyper file output (auto-generated)
├── backups/                             # Hyper file backups (auto-generated)
└── logs/                                # Log files (auto-generated)
```

## Setup

```bash
python -m venv .odbcenv
.odbcenv\Scripts\activate
pip install -r requirements.txt
```

> Requires the internal `csm_commonlib` package for database connectivity, logging, and Tableau publishing.

`requirements.txt` is intentionally unpinned: each listed package is imported by the pipeline and pip resolves the latest compatible release.

### Running on GitLab

`.gitlab-ci.yml` is a single `etl` job, no image build. It uses the same network settings as the FMM pipeline: the Python 3.12 image from the internal Harbor mirror, the corporate proxy, and Nexus as pip's trusted host. It then does `pip install -r requirements.txt`, `python main.py --test`, and `python main.py $ETL_ARGS`.

`csm_commonlib` connects to Tibco over JDBC via JPype, so the job first installs a headless JRE with apt and sets `JAVA_HOME`; without it `main.py --test` fails with "No JVM shared library file (libjvm.so) found".

The job streams query results in chunks (`ETL_FETCH_CHUNKSIZE=100000`, using `execute_query(chunksize=...)` from `csm_commonlib`), converting each chunk to Polars as it arrives, so the full history query never sits whole on the Java heap or in pandas. Locally the same thing is `database.fetch_chunksize` in `config.yaml`. It also disables `csm_commonlib`'s 300 s JDBC query timeout (`CSM_TIBCO_QUERY_TIMEOUT_SECONDS=0`), which the full history query can exceed.

The Hyper export launches Tableau's `hyperd` engine, which by default assumes it may use 80% of the machine's memory. The job caps it (`ETL_HYPER_MEMORY_LIMIT=2g`) and writes the table in batches (`ETL_HYPER_BATCH_ROWS=250000`); locally the same settings are `export.hyper_memory_limit` / `export.hyper_batch_rows` in `config.yaml`.

The JDBC result sets live on the Java heap, so the job also sets `JAVA_TOOL_OPTIONS=-XX:MaxRAMPercentage=75` to let the JVM use most of the container's memory; the default 25% overflows on the full history query with "Java heap space". If it still overflows, give the runner more memory or set `database.parallel_fetch: false` in `config.yaml` so only one result set is in memory at a time.

**Seeding the history cache (required).** A fresh runner has no `cache/`, so the first run would execute the full history query: millions of rows through the JDBC bridge, which took over an hour and exhausted an 8 GB runner. The job therefore refuses to start without the caches (`ETL_REQUIRE_CACHE=1`) and instead downloads them from the package registry. Upload your local caches once to the project's generic package registry; the job downloads any cache file that is missing before running. From a machine with a working `cache/` folder, using a personal access token with `api` scope:

```bash
PROJECT_ID=<project id from the GitLab project page>
for f in stories_history_cache.parquet epics_history_cache.parquet; do
  curl --header "PRIVATE-TOKEN: <token>" --upload-file "cache/$f" \
    "https://gitlab.us.lmco.com/api/v4/projects/$PROJECT_ID/packages/generic/history-cache/seed/$f"
done
```

After the first successful run the GitLab job cache takes over and the seed is only used again if that cache is lost. With the cache present each daily run fetches only recent history and finishes in minutes, as it does on a workstation. Set `ETL_REQUIRE_CACHE=0` only if you really want CI to run the full bootstrap, and `ETL_PARALLEL_FETCH=0` to run queries one at a time.

`csm-commonlib` is installed by pip cloning it from this GitLab. The job authenticates that clone with the job token and points git at the runner's `CI_SERVER_TLS_CA_FILE` so GitLab's certificate is trusted. Two prerequisites:

- the `csm-commonlib` project lists this project under Settings → CI/CD → Job token permissions;
- the runner is configured with `tls-ca-file` (which is what makes its own checkout work). If `CI_SERVER_TLS_CA_FILE` is empty on your runner, ask the runner admins, or add a File-type CI variable with the corporate CA and set `GIT_SSL_CAINFO` to it.

The job runs on every pipeline; schedule it from CI/CD → Schedules. The history cache in `cache/` persists through the GitLab cache and `output/` + `logs/` are uploaded as artifacts for two weeks.

CI variables to set (Settings → CI/CD → Variables, or on the schedule):

| Variable | Purpose |
|----------|---------|
| `ETL_ARGS` | Arguments for `main.py`. Empty exports hyper files only; `--publish` pushes to Tableau tst + prd, `--publish-tst` to tst only. |
| `CSM_TIBCO_DATABASE_USERNAME` | Database user for the Tibco connection. `csm_commonlib` reads it from the environment when no credential store is available. |
| `CSM_TIBCO_DATABASE_PASSWORD` | Masked. Password for that user. |
| `TABLEAU_EXTERNAL_TOKEN` | Masked. Personal Access Token secret for a target with `token_name` set. |

Without the two `CSM_TIBCO_DATABASE_*` variables the job stops at `main.py --test` with "Environment variables for service 'csm_tibco_database' are not set".

### Tableau Personal Access Tokens

Servers behind single sign-on reject username/password sign-ins through the REST API (Tableau error 401001) even when the same password works in the browser. For those targets sign in with a Personal Access Token instead:

1. On that Tableau server open *My Account Settings → Personal Access Tokens*, create a token and copy its secret (shown once).
2. In `config.yaml` set `token_name` on the target to the token's name.
3. Export the secret as `TABLEAU_<TARGET>_TOKEN`, e.g. for the `external` target:

   ```bash
   export TABLEAU_EXTERNAL_TOKEN="<secret>"
   ```

   In GitLab add it as a masked CI variable with the same name. A different variable name can be given with `token_env`.

Targets without `token_name` keep using the stored username/password through `csm_commonlib`.

## Usage

```
python main.py [pipeline] [action] [options]
```

**Pipelines** — pick which data to process (default: both):

| Flag | Description |
|------|-------------|
| *(none)* | Run both stories and epics |
| `--stories` | Stories only |
| `--epics` | Epics only |

**Actions** — what to do (default: full run + export):

| Flag | Description |
|------|-------------|
| *(none)* | Full pipeline: fetch, cache, transform, export hyper |
| `--update-cache` | Update history caches only (no hyper export) |
| `--test` | Test database connection and exit |
| `--query` | Open interactive SQL shell after pipeline completes |
| `--query-only` | Open SQL shell from cached data (skip pipeline entirely) |

**Publishing** — push hyper files to Tableau Server:

| Flag | Description |
|------|-------------|
| `--publish` | Publish to the internal Tableau servers (tst + prd) |
| `--publish-tst` | Publish to TST only |
| `--publish-prd` | Publish to PRD only |
| `--publish-external` | Publish to the external Tableau server — never implied by `--publish` |

**Options:**

| Flag | Description |
|------|-------------|
| `--force` | Bypass cache shrinkage safety check (use if cache needs to shrink) |
| `--verbose` | Show full per-column stats tables after each step (slower at large row counts) |
| `--csv` | Also write each exported table as a CSV (same columns as the `.hyper`) into `paths.csv_dir`, default `output/csv/` |

### Examples

```bash
# Run everything (stories + epics), export hyper files
python main.py

# Run only epics, publish to TST
python main.py --epics --publish-tst

# Update stories cache without exporting
python main.py --update-cache --stories

# Force a cache rebuild when data legitimately shrank
python main.py --epics --update-cache --force

# Explore cached data without hitting the database
python main.py --query-only

# Run epics pipeline, then drop into SQL shell to inspect results
python main.py --epics --query

# Publish both pipelines to production
python main.py --publish-prd

# Publish to the external server (always requires the explicit flag)
python main.py --publish-external

# Run epics and also drop EPICS.csv, EPICS_ACRP.csv, FEATURE_BURNUP.csv into output/csv/
python main.py --epics --csv
```

Flags can be combined freely: `python main.py --stories --publish-tst --query`

## Pipelines

### Stories

1. Fetch summary data and history snapshots from Tibco
2. Update incremental history cache
3. Fill missing Monday snapshots (synthetic)
4. Drop history rows dated today — the live summary supplies today's rows, so stories aren't double-counted on snapshot days (the cache still keeps the official snapshot)
5. Union summary with history, fetch and join epics lookup
6. Apply transformations (`LAST_UPDATED`, `PROJECT_NAME_VERSION`, `SPRINT_NAME_ALT`, `SNAPSHOT_DATE_ALT`, `PI_FROM_SPRINT`, column renaming)
7. Export to `STORIES.hyper`
8. Optionally publish to Tableau Server

### Epics

The epic queries return **one row per feature** (per snapshot for history). The Epic level is commented out in the SQL because joining it repeated each feature once per child epic, inflating feature estimates. The history cache is keyed on `FEATURE_KEY`; a cache built before this change is epic-grain, so delete `cache/epics_history_cache.parquet` once and the next run reseeds it from the full history query. (The run also warns whenever a history query gains or loses a column compared with the cache; same fix.)

1. Fetch summary data and history snapshots from Tibco
2. Update incremental history cache
3. Fill missing Monday snapshots (synthetic)
4. Drop history rows dated today (the live summary supplies today's rows — same double-count guard as stories), union summary with history, apply transformations (`LAST_UPDATED`, sprint parsing, `MIN_SPRINT`/`MAX_SPRINT`)
5. Export to `EPICS.hyper`
6. Build ACRP release range view and export to `EPICS_ACRP.hyper`
7. Build feature burn-up view and export to `FEATURE_BURNUP.hyper`
8. Optionally publish all hyper files to Tableau Server

**One row per feature, exact story points.** The agile rollup (`AgileSummary.sql` / `AgileHistory.sql`) is grouped by feature *and story PI*, so a feature whose stories carry several PI tags (a stale tag, a story carried into the next PI, unscheduled stories with no PI) used to get one EPICS row per PI, with `FEATURE_ESTIMATE` / `BV` repeated on each. The rollup is now summed per feature before the join (`collapse_agile`), so EPICS has **exactly one row per feature per snapshot**: `TOTAL_ESTIMATE` / `DONE_ESTIMATE` / `OPEN_ESTIMATE` / `SPRINT_COUNT` are the feature's full story-point totals, `BEGIN_DATE` / `END_DATE` the earliest and latest sprint dates, and `PROGRAM_INCREMENT` is the feature's own PI (`FEATURE_PI`). Plain `SUM` / `COUNT` of feature-level fields is correct again. The per-PI split is kept as columns: `TOTAL_IN_FEATURE_PI` / `DONE_IN_FEATURE_PI` (points from stories in the feature's own PI), `OFF_PI_ESTIMATE` (everything else: spillover, pre-work, unscheduled), `PI_COUNT` (distinct PIs the stories touched; 1 = fully on plan) and `STORY_PIS` (which ones). Per-story PI detail stays in `STORIES.hyper`.

### Feature Burn-Up

A long-format date-event dataset built from `FeatureBurnup.sql` (Feature rows of the epic summary source, with `SUMMARY` pulled from the Customer Epic level):

1. Renames the database `LAST_UPDATED` to `SNAPSHOT_DATE` (midnight-normalized); keeps the raw value as `IMET_SUMMARY_LAST_UPDATED`; derives `SOURCE_TYPE` (`"summary"`) and `TARGET_END_REF`
2. Unpivots `TARGET_END` / `RESOLVED` / `PLANNED_END` into `DATE_TYPE` + `DATE_VALUE` (midnight-normalized) rows
3. Flags per row: `DONE_FEATURES` (resolved + status done/accepted), `PROJECTED_FEATURES` (target end + status **not** done/accepted/cancelled), `PLANNED_FEATURES` (planned end, any status)
4. Adds a fresh `LAST_UPDATED` = pipeline run time converted to US Central (DST-aware) as a data-freshness stamp
5. Drops rows with a null `DATE_VALUE`

### ACRP (Active Capability Release Plan)

A derived view from epics data that maps features and sub-capabilities to their target release ranges:

1. Filters rows where `SNAPSHOT_DATE` is null and `FEATURE_KEY` or `SUBCAPABILITY_KEY` is not null
2. Splits comma-delimited `FEATURE_FIX_VERSION` into individual rows
3. Computes min/max target release per `FEATURE_KEY`
4. Joins the release range back to produce the final dataset

`EPICS_ACRP.hyper` uses the same column names as `EPICS.hyper` (Title Case: `Feature Key`, `Feature Fix Version`, ...) plus `Min Target Release` / `Max Target Release`, so the two Tableau datasources line up field for field.

### Sprint Range

Parses `SPRINT_NAME` (e.g., `"Team Alpha PI 26.1.2"`) to extract the sprint version and computes `MIN_SPRINT` / `MAX_SPRINT` per `SNAPSHOT_DATE` + `PROGRAM_INCREMENT`. The `IP` (Innovation & Planning) sprint sorts as the highest value in each PI.
Only sprints that belong to the row's own PI count toward its range (a story tagged `PI 26.1` but worked in sprint `26.2.1` is ignored, with a warning), and an unparseable sprint name gives a null range instead of `0.0.0`.
Each epic row also carries `SPRINT_NAMES`, the sprint names its PI's range was built from, in sprint order.
`CURRENT_SPRINT` is the sprint of the row's PI that contains the row's date (today for the live row, the snapshot date for history rows), e.g. `26.3.4`; blank when the PI isn't running on that date (not started yet, or past its last sprint's end date). A date that falls in a hole in the sprint dates (between one sprint's end and the next one's start, or in a sprint with no end date yet) takes the most recently started sprint of the PI instead of going blank. Sprint dates are hand-entered and can overlap, so one sprint per PI is kept (the latest version), which keeps EPICS at one row per feature.

## Interactive SQL Query Mode

Run any pipeline with `--query` to open an interactive SQL shell powered by Polars `SQLContext`. Query the final DataFrames directly without loading Tableau or hitting the database.

```
sql> SELECT FEATURE_KEY, MIN_SPRINT, MAX_SPRINT FROM epics WHERE PROGRAM_INCREMENT = 'PI 26.1' LIMIT 5

 FEATURE_KEY   MIN_SPRINT   MAX_SPRINT
 FEAT-1234     26.1.1       26.1.IP
 FEAT-1235     26.1.1       26.1.IP
 FEAT-1236     26.1.1       26.1.IP
 FEAT-1237     26.1.1       26.1.IP
 FEAT-1238     26.1.1       26.1.IP
  5 row(s)
```

**Available commands:**

| Command | Description |
|---------|-------------|
| Any SQL query | Runs against in-memory DataFrames |
| `tables` | List available tables and row counts |
| `schema <table>` | Show column names and dtypes |
| `describe <table>` | Column stats (nulls, uniques, min/max) |
| `sample <table> [n]` | Show n random rows (default: 10) |
| `count <table>` | Quick row count |
| `export csv <file>` | Export last result to CSV |
| `export parquet <file>` | Export last result to Parquet |
| `save <name>` | Save last result as a new queryable table |
| `history` | Show query history |
| `!<n>` | Re-run query #n from history |
| `exit` | Exit the SQL shell |

**Available tables:** `stories`, `epics`, `acrp`, `burnup` (depending on which pipelines ran)

> Results are capped at 100 rows by default. Use `LIMIT` to override.

### Standalone SQL Shell

The `sql_shell` package can also be used independently — no pipeline required:

```bash
# Load individual files
python -m sql_shell data.parquet

# Load all parquet/CSV files from a directory
python -m sql_shell ./cache/

# Custom table names
python -m sql_shell --name epics epics.parquet --name stories stories.parquet
```

See [`sql_shell/README.md`](sql_shell/README.md) for full documentation.

## Synthetic Snapshots

The pipeline checks the last 4 Mondays and fills any gaps in the history cache automatically. If the database is missing a Monday snapshot, the pipeline synthesizes one from the current summary data:

- Rows are stamped with the missing Monday's `SNAPSHOT_DATE` and `IS_SYNTHETIC = True`
- When the database later provides the real snapshot, the next pipeline run's anti-join replaces the synthetic rows with real data automatically
- This ensures Tableau reports always have continuous weekly data, even when the source database has gaps

```
History cache:  Feb 23 ✓  |  Mar 2 ✓  |  Mar 9 ✗  |  Mar 16 ✗
                                          ↓              ↓
After fill:     Feb 23 ✓  |  Mar 2 ✓  |  Mar 9 ★  |  Mar 16 ★
                                        (synthetic)   (synthetic)

Next run (DB has Mar 9 now):
                Feb 23 ✓  |  Mar 2 ✓  |  Mar 9 ✓  |  Mar 16 ★
                                        (replaced)   (synthetic)
```

## Architecture

```
   Tibco DB ──ODBC──> run_query() ──> pl.DataFrame
                                          │
                          ┌───────────────┤
                          │               │
                    summary data    history cache
                          │          (scan_parquet)
                          │               │
                          │    fill_missing_snapshots()
                          │     (synthesize missing Mondays)
                          │               │
                          └──── union ────┘
                                  │
                           data_functions()
                            (transforms)
                                  │
                        ┌─────────┴─────────┐
                        │                   │
                   export_hyper()      build_acrp()
                   (Arrow → pantab)         │
                        │              export_hyper()
                        │                   │
                   publish_hyper()    publish_hyper()
                  (tst / prd)        (tst / prd)
```

## Features

- **Polars** — Multi-threaded DataFrame operations, native anti-joins, and Arrow-based memory for fast processing at 4M+ rows
- **Zero-copy Hyper export** — Exports via Polars → Arrow → pantab, bypassing pandas entirely to avoid memory doubling on large datasets
- **Lazy caching** — History data cached as `.parquet`; `scan_parquet` lazily reads only the rows needed for the incremental merge, avoiding full cache loads into memory
- **Synthetic snapshots** — Automatically fills missing snapshots from summary data; replaced by real data on the next pipeline run. Snapshot day and lookback weeks are configurable.
- **Interactive SQL** — Query final DataFrames with standard SQL via `--query` for debugging and data validation; also available standalone via `python -m sql_shell`
- **Sprint parsing** — Extracts sprint versions from names, handles IP sprints, and computes min/max per snapshot and program increment using numeric sort keys
- **Automatic backups** — Previous hyper files and cache files are timestamped and saved before overwrite, with configurable rotation
- **Summary statistics** — With `--verbose`, each step logs a formatted table with column dtypes, null counts/percentages, unique values, min/max, and memory usage; by default a fast one-line summary is shown
- **Parallel fetching** — Independent SQL queries run concurrently (configurable via `database.parallel_fetch` / `database.max_parallel_queries`)
- **Rich console output** — Color-coded progress spinners, step indicators, and formatted tables via [Rich](https://github.com/Textualize/rich)
- **Multi-environment Tableau publishing** — Publish hyper files to TST and PRD with `--publish` (or one of them with `--publish-tst` / `--publish-prd`); the external server publishes only with an explicit `--publish-external`
- **Incremental updates** — Only recent history is fetched and merged on subsequent runs, with a safety check preventing cache shrinkage beyond a configurable threshold (default: 2%)
- **Memory-efficient pipeline** — Intermediate DataFrames are freed eagerly, stats are computed once and shared across logger and console display

## Dashboard mockup

`dashboards/` holds a React + CSS mockup of the Program Metrics (PI) Tableau sheet in a glass theme, driven by sample story rows in the shape of `STORIES.hyper` that are aggregated into the feature table and the burn-up. See `dashboards/README.md` for how to run it.
