# component-pipeline

A small data-engineering project built stage by stage around electronic-component data: part number, manufacturer, category, lifecycle and price. Three sources are ingested, mapped into one schema, cleaned with measured quality checks, and written as layered data files.

Every pipeline step is a class that inherits from an abstract `BaseStage`, and the pipeline itself is described in a config file.

## Pipeline

```
api_source (JSON API) -------+
scrape_source (HTML page) ---+--> raw JSONL -> clean (3 quality checks) -> clean JSONL
oracle_source (Oracle 23ai) -+
```

- `BaseStage` subclasses implement `run()` and inherit `execute()`, which adds logging, timing and error handling around it.
- `config/pipeline.json` lists the sources and the stages, so adding or removing a step is a config edit, not a code change.
- The raw layer keeps each row exactly as the source returned it, tagged with `_source`.
- The cleaning step exists twice, in pandas (`config/pipeline_stage4_pandas.json`) and in PySpark (`config/pipeline.json`). Both read the same raw rows and produce the same output; the pandas version stays as the reference the Spark version is tested against.

## Stack

Python 3.11+ · requests · BeautifulSoup4 · pandas · PySpark 4 (needs Java 17 or 21) · Oracle Database 23ai Free in Docker · python-oracledb · pytest · JSON Lines

Planned: Kafka, Airflow, Postgres, FastAPI, Amazon Bedrock.

## Status

| Stage | Scope | Status |
| --- | --- | --- |
| 1 | Project skeleton, `BaseStage` / `BaseSource`, JSON API source, raw JSONL layer | Done |
| 2 | Second source (HTML scraping), one schema for both sources, pandas cleaning with three quality checks and a JSON quality report | Done |
| 3 | The same cleaning in PySpark over the same raw layer, checked row by row against the pandas output | Done |
| 4 | Third source: a supplier parts table in Oracle Free on Docker, read with python-oracledb in thin mode | Done |
| 5 | Kafka between the sources and the processing layer | Planned |
| 6 | Airflow orchestration | Planned |
| 7 | LLM classification step (Bedrock) | Planned |
| 8 | Postgres star schema | Planned |
| 9 | FastAPI interface | Planned |

Stages 1 to 4 run end to end. A full run reads 200 records from the JSON API, 80 rows from the HTML page and 120 rows from the Oracle supplier table, writes 400 raw rows, then cleaning removes 65 duplicates, fills 30 missing prices and flags 22 unsupported lifecycle values, leaving 335 clean rows (199 from the API, 60 from the HTML page, 76 from Oracle). The counts land in `data/processed/quality_report.json` (pandas) or `quality_report_spark.json` (Spark) on every run.

`config/pipeline_stage3.json` runs the same pipeline with the two HTTP sources only, which reproduces the earlier 280 raw rows to 260 clean rows.

## How to run

Three things have to be in place: Java 17 or 21 for Spark, Docker for the Oracle container, and the Python dependencies.

```powershell
java -version
```

If that prints 11 (or nothing is installed):

```powershell
winget install --id EclipseAdoptium.Temurin.17.JDK -e
```

Open a new terminal afterwards and check again.

```powershell
docker version
```

That has to print a client and a server section. If the command is missing, install Docker Desktop, start it, and make sure it is using the WSL 2 backend.

Then, from the project folder:

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
Copy-Item .env.example .env
```

Start the database once. The first start pulls about 1.5 GB and takes 2 to 5 minutes; the scripts in `docker/oracle/init` create the `PIPELINE` user and the `SUPPLIER_PARTS` table on that first start.

```powershell
cd docker\oracle
docker compose up -d
docker compose logs -f oracle     # wait for: DATABASE IS READY TO USE!
cd ..\..
```

Check the database before running the pipeline:

```powershell
.\.venv\Scripts\python.exe scripts\check_oracle.py
```

That prints the DSN, the row count and two sample rows, or tells you what is missing.

Then the mock service in one window and the pipeline in another:

```powershell
# window 1: mock service, keep it running
.\.venv\Scripts\python.exe scripts\mock_api.py

# window 2: the pipeline
.\.venv\Scripts\python.exe run_pipeline.py
```

macOS / Linux, from the project folder:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env

(cd docker/oracle && docker compose up -d)     # once, then wait for "DATABASE IS READY TO USE!"
python scripts/check_oracle.py

python scripts/mock_api.py                     # window 1
python run_pipeline.py                         # window 2
```

Tests, offline. One test starts a real Spark session (skipped without Java 17+) and one talks to the Oracle container (skipped when nothing answers on port 1521):

```bash
python -m pytest -q      # 100 passed, 1 skipped
```

To run the pandas path instead of Spark, on the same three sources:

```bash
python run_pipeline.py --config config/pipeline_stage4_pandas.json
```

To go back to the two-source pipeline from stage 3:

```bash
python run_pipeline.py --config config/pipeline_stage3.json
```

The first Spark run takes about 30 seconds: the JVM starts, the session warms up, and then the job itself runs in under a second.

## The supplier table

`docker/oracle/init/01_supplier_parts.sql` creates the user, the table and 120 seed rows. The table has one row per part and supplier (`PRIMARY KEY (PART_NUMBER, SUPPLIER)`), so the same part can be offered by two suppliers, which is exactly the duplicate the cleaning stage then has to resolve.

The seed file is generated, together with the test fixture, by:

```bash
python scripts/make_supplier_seed.py
```

That script is the single source of truth for both files: `tests/fixtures/supplier_parts.json` holds the same rows, so the offline tests describe the same table the container creates. The scripts in `init/` run once, on the first start with an empty volume. After changing the seed data:

```powershell
cd docker\oracle
docker compose down -v
docker compose up -d
```

The Oracle source reads with python-oracledb in thin mode, which needs no Oracle client libraries. It selects `SUPPLIER_PARTS` in a fixed order and turns Oracle types into JSON-safe ones (`NUMBER` to float, `DATE` to ISO text) before the rows reach the raw layer.

## Layout

| Path | Purpose |
| --- | --- |
| `src/pipeline/base.py` | `BaseStage`, `BaseSource`, `StageError` |
| `src/pipeline/schema.py` | canonical fields, per-source field maps, value normalization, price rounding |
| `src/pipeline/sources/` | JSON API source, HTML scraping source, Oracle source |
| `src/pipeline/normalize.py` | all sources into one schema |
| `src/pipeline/clean.py` | pandas cleaning and the three quality checks |
| `src/pipeline/spark_clean.py` | the same cleaning in PySpark, plus the Java check |
| `src/pipeline/storage.py` | JSON Lines writer |
| `src/pipeline/config.py`, `runner.py` | settings, stage builder, run loop |
| `config/pipeline.json` | the current pipeline: three sources, Spark cleaning |
| `config/pipeline_stage1.json` … `pipeline_stage3.json` | the earlier pipelines, kept for comparison |
| `config/pipeline_stage4_pandas.json` | the three-source pipeline with pandas cleaning |
| `docker/oracle/` | `docker-compose.yml` and the seed script for Oracle Free |
| `scripts/mock_api.py` | local mock service (JSON and HTML) |
| `scripts/check_oracle.py` | prints the Oracle row count, or what is missing |
| `scripts/make_supplier_seed.py` | generates the seed script and the test fixture |
| `tests/` | 101 tests: offline, plus one real Spark session and one live Oracle check that skip when unavailable |

## Data

All data is synthetic. The component rows come from `scripts/mock_api.py`, and the supplier rows are generated by `scripts/make_supplier_seed.py`. No real vendor site, API or supplier database is used. Pointing a source at a real endpoint means changing the URL or DSN in `.env` and adding a field map entry in `src/pipeline/schema.py`.
