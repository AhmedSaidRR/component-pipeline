# component-pipeline

A small data-engineering project built stage by stage around electronic-component data: part number, manufacturer, category, lifecycle and price. Three sources are ingested, put on a Kafka topic, mapped into one schema, cleaned with measured quality checks, and written as layered data files.

Every pipeline step is a class that inherits from an abstract `BaseStage`, and the pipeline itself is described in a config file.

## Pipeline

```
api_source (JSON API) -------+
scrape_source (HTML page) ---+--> raw JSONL -> Kafka topic -> consumer -> clean -> clean JSONL
oracle_source (Oracle 23ai) -+
```

- `BaseStage` subclasses implement `run()` and inherit `execute()`, which adds logging, timing and error handling around it.
- `config/pipeline.json` lists the sources and the stages, so adding or removing a step is a config edit, not a code change.
- The raw layer keeps each row exactly as the source returned it, tagged with `_source`.
- The cleaning step exists twice, in pandas (`config/pipeline_stage4_pandas.json`) and in PySpark (`config/pipeline.json`). Both read the same raw rows and produce the same output; the pandas version stays as the reference the Spark version is tested against.
- `config/pipeline_kafka.json` is the same pipeline with the broker in the middle: the sources publish to a topic and the cleaning stage reads from it. The output is byte-identical to the direct run.

## Stack

Python 3.11+ · requests · BeautifulSoup4 · pandas · PySpark 4 (needs Java 17 or 21) · Apache Kafka in Docker (KRaft, no ZooKeeper) · confluent-kafka · Oracle Database 23ai Free in Docker · python-oracledb · pytest · JSON Lines

Planned: Airflow, Postgres, FastAPI, Amazon Bedrock.

## Status

| Stage | Scope | Status |
| --- | --- | --- |
| 1 | Project skeleton, `BaseStage` / `BaseSource`, JSON API source, raw JSONL layer | Done |
| 2 | Second source (HTML scraping), one schema for both sources, pandas cleaning with three quality checks and a JSON quality report | Done |
| 3 | The same cleaning in PySpark over the same raw layer, checked row by row against the pandas output | Done |
| 4 | Third source: a supplier parts table in Oracle Free on Docker, read with python-oracledb in thin mode | Done |
| 5 | Kafka between the sources and the processing layer, with a producer and a consumer stage | Done |
| 6 | Airflow orchestration | Planned |
| 7 | LLM classification step (Bedrock) | Planned |
| 8 | Postgres star schema | Planned |
| 9 | FastAPI interface | Planned |

Stages 1 to 5 run end to end. A full run reads 200 records from the JSON API, 80 rows from the HTML page and 120 rows from the Oracle supplier table, writes 400 raw rows, publishes them to a Kafka topic, reads them back, then cleaning removes 65 duplicates, fills 30 missing prices and flags 22 unsupported lifecycle values, leaving 335 clean rows (199 from the API, 60 from the HTML page, 76 from Oracle). The counts land in `data/processed/quality_report.json` (pandas) or `quality_report_spark.json` (Spark) on every run.

`config/pipeline_stage3.json` runs the two HTTP sources only, which reproduces the earlier 280 raw rows to 260 clean rows.

## How to run

Four things have to be in place: Java 17 or 21 for Spark, Docker for the Oracle database and the Kafka broker, and the Python dependencies.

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

Start the two containers once. The database takes 2 to 5 minutes on the first start (it pulls about 1.5 GB); the broker takes under a minute.

```powershell
cd docker\oracle
docker compose up -d
docker compose logs -f oracle     # wait for: DATABASE IS READY TO USE!
cd ..\..

cd docker\kafka
docker compose up -d
docker compose logs -f kafka      # wait for: Kafka Server started
cd ..\..
```

Create the database user and the supplier rows, and check both services:

```powershell
.\.venv\Scripts\python.exe scripts\seed_oracle.py
.\.venv\Scripts\python.exe scripts\check_oracle.py
.\.venv\Scripts\python.exe scripts\check_kafka.py
```

`seed_oracle.py` creates only what is missing, so it is safe to run again at any time. `check_oracle.py` checks the port, the login and the row count, and repairs the database itself if the user or the table is missing.

Then the mock service in one window and the pipeline in another:

```powershell
# window 1: mock service, keep it running
.\.venv\Scripts\python.exe scripts\mock_api.py

# window 2: the pipeline through Kafka
.\.venv\Scripts\python.exe run_pipeline.py --config config\pipeline_kafka.json
```

macOS / Linux, from the project folder:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env

(cd docker/oracle && docker compose up -d)     # once, wait for "DATABASE IS READY TO USE!"
(cd docker/kafka && docker compose up -d)      # once, wait for "Kafka Server started"
python scripts/seed_oracle.py
python scripts/check_oracle.py
python scripts/check_kafka.py

python scripts/mock_api.py                     # window 1
python run_pipeline.py --config config/pipeline_kafka.json   # window 2
```

Tests, offline. Two tests talk to the running services and skip themselves when they are not there: the Spark session (skipped without Java 17+) and the live Oracle and Kafka checks (skipped when nothing answers on 1521 or 9092).

```bash
python -m pytest -q      # 122 passed, 2 skipped
```

Other pipelines:

```bash
python run_pipeline.py                                  # three sources, Spark, no broker
python run_pipeline.py --config config/pipeline_stage4_pandas.json   # the same, pandas
python run_pipeline.py --config config/pipeline_stage3.json          # two sources, stage 3 numbers
```

The first Spark run takes about 30 seconds: the JVM starts, the session warms up, and then the job itself runs in under a second.

## Kafka

`docker/kafka/docker-compose.yml` runs one Apache Kafka container in KRaft mode, so there is no ZooKeeper. The client on Windows connects to `127.0.0.1:9092`; inside the Docker network the broker answers as `kafka:19092`.

`KafkaProducerStage` publishes every record as one JSON message, keyed by part number, and passes the records on unchanged, so the raw layer is written whether or not the broker is in the path. `KafkaConsumerStage` reads them back and returns them as records; it stops when the topic has been quiet for a few seconds after the last message, or at `max_messages`, and it raises instead of returning an empty list when nothing arrives.

Every run publishes to its own topic: the config builds the topic name from `KAFKA_TOPIC_PREFIX` plus a run id that `load_settings()` creates once per process (`components-raw-20261217T031500Z`, for example). A second run therefore never reads the first run's messages, and the row counts stay exact. To keep one topic instead, drop `${PIPELINE_RUN_ID}` from the topic in the config.

## The supplier table

`docker/oracle/docker-compose.yml` runs Oracle Database 23ai Free. The database is created and filled by the pipeline, not by the container image:

```bash
python scripts/seed_oracle.py
```

The Free image ships a pre-built database, so scripts mounted under `/container-entrypoint-initdb.d/setup` never run: Oracle only runs setup scripts when it creates a database, and this image copies one in instead. The hook that does run on every start is `/container-entrypoint-initdb.d/startup`, which is a poor home for a `CREATE USER` because it would be retried on every restart. So seeding is a script: it logs in as the admin user, checks whether the `pipeline` user and the `SUPPLIER_PARTS` table exist, and creates only what is missing. The rows are written with `MERGE`, so a half-filled table is completed without duplicates and a full one is left alone.

The table has one row per part and supplier (`PRIMARY KEY (PART_NUMBER, SUPPLIER)`), so the same part can be offered by two suppliers, which is the duplicate the cleaning stage then resolves. `docker/oracle/reference-schema.sql` is the same table as plain SQL, for reading; nothing runs it.

The row data, the test fixture and that SQL file all come from `pipeline.oracle_seed.build_rows`, and `scripts/make_supplier_seed.py` writes the files from it:

```bash
python scripts/make_supplier_seed.py
```

`tests/fixtures/supplier_parts.json` holds exactly those rows, so the offline tests describe the same table the database gets.

## Layout

| Path | Purpose |
| --- | --- |
| `src/pipeline/base.py` | `BaseStage`, `BaseSource`, `StageError` |
| `src/pipeline/schema.py` | canonical fields, per-source field maps, value normalization, price rounding |
| `src/pipeline/sources/` | JSON API source, HTML scraping source, Oracle source |
| `src/pipeline/normalize.py` | all sources into one schema |
| `src/pipeline/clean.py` | pandas cleaning and the three quality checks |
| `src/pipeline/spark_clean.py` | the same cleaning in PySpark, plus the Java check |
| `src/pipeline/kafka_io.py` | producer and consumer stages |
| `src/pipeline/oracle_seed.py` | creates the supplier user, table and rows, idempotently |
| `src/pipeline/storage.py` | JSON Lines writer |
| `src/pipeline/config.py`, `runner.py` | settings, stage builder, run loop |
| `config/pipeline.json` | three sources, Spark cleaning (the default) |
| `config/pipeline_kafka.json` | the same with Kafka between the raw layer and the cleaning |
| `config/pipeline_stage1.json` … `pipeline_stage3.json` | the earlier pipelines, kept for comparison |
| `config/pipeline_stage4_pandas.json` | the three-source pipeline with pandas cleaning |
| `docker/oracle/` | `docker-compose.yml` and the reference SQL for Oracle Free |
| `docker/kafka/` | `docker-compose.yml` for a single KRaft broker |
| `scripts/mock_api.py` | local mock service (JSON and HTML) |
| `scripts/seed_oracle.py`, `scripts/check_oracle.py` | create and verify the supplier table |
| `scripts/check_kafka.py` | verify the broker before a run |
| `scripts/make_supplier_seed.py` | writes the fixture and the reference SQL |
| `tests/` | 124 tests: offline, plus one real Spark session, one live Oracle check and one live Kafka check that skip when unavailable |

## Data

All data is synthetic. The component rows come from `scripts/mock_api.py`, and the supplier rows are generated by `pipeline.oracle_seed.build_rows`. No real vendor site, API or supplier database is used. Pointing a source at a real endpoint means changing the URL or DSN in `.env` and adding a field map entry in `src/pipeline/schema.py`.
