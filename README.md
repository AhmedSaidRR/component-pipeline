# component-pipeline

A small data-engineering project built stage by stage around electronic-component data: part number, manufacturer, category, lifecycle and price. Two sources are ingested, mapped into one schema, cleaned with measured quality checks, and written as layered data files.

Every pipeline step is a class that inherits from an abstract `BaseStage`, and the pipeline itself is described in a config file.

## Pipeline

```
api_source (JSON API) ---+
                         +--> raw JSONL -> normalize -> clean (3 quality checks) -> clean JSONL
scrape_source (HTML) ----+
```

- `BaseStage` subclasses implement `run()` and inherit `execute()`, which adds logging, timing and error handling around it.
- `config/pipeline.json` lists the sources and the stages, so adding or removing a step is a config edit, not a code change.
- The raw layer keeps each row exactly as the source returned it (tagged with `_source`), so cleaning can be re-run without hitting the sources again.

## Stack

Python 3.9+ · requests · BeautifulSoup4 · pandas · pytest · JSON Lines

Planned: PySpark, Kafka, Airflow, Postgres, FastAPI, Amazon Bedrock.

## Status

| Stage | Scope | Status |
| --- | --- | --- |
| 1 | Project skeleton, `BaseStage` / `BaseSource`, JSON API source, raw JSONL layer | Done |
| 2 | Second source (HTML scraping), one schema for both sources, pandas cleaning with three quality checks and a JSON quality report | Done |
| 3 | PySpark cleaning over the same raw layer | Planned |
| 4 | Kafka between the sources and the processing layer | Planned |
| 5 | Airflow orchestration | Planned |
| 6 | LLM classification step (Bedrock) | Planned |
| 7 | Postgres star schema | Planned |
| 8 | FastAPI interface | Planned |

Stages 1 and 2 run end to end. A run reads 200 records from the JSON API and 80 rows from the HTML page, writes 280 raw rows, then cleaning removes 20 duplicates, fills 22 missing prices and flags 13 unsupported lifecycle values, leaving 260 clean rows. The counts are written to `data/processed/quality_report.json` on every run.

## How to run

The data comes from a local mock service (one JSON endpoint and one HTML page), so no API key or network access is needed after installation.

Windows (PowerShell), from the project folder:

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
Copy-Item .env.example .env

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

python scripts/mock_api.py      # window 1
python run_pipeline.py          # window 2
```

Tests run offline and need no server:

```bash
python -m pytest -q      # 65 passed
```

To run the first source only:

```bash
python run_pipeline.py --config config/pipeline_stage1.json
```

## Layout

| Path | Purpose |
| --- | --- |
| `src/pipeline/base.py` | `BaseStage`, `BaseSource`, `StageError` |
| `src/pipeline/schema.py` | canonical fields, per-source field maps, value normalization |
| `src/pipeline/sources/` | JSON API source and HTML scraping source |
| `src/pipeline/normalize.py` | both sources into one schema |
| `src/pipeline/clean.py` | pandas cleaning and the three quality checks |
| `src/pipeline/storage.py` | JSON Lines writer |
| `src/pipeline/config.py`, `runner.py` | settings, stage builder, run loop |
| `config/pipeline.json` | sources and stages of the current pipeline |
| `scripts/mock_api.py` | local mock service (JSON and HTML) |
| `tests/` | 65 offline tests |

## Data

All data is synthetic and generated locally by `scripts/mock_api.py`. No real vendor site or API is used. Pointing a source at a real endpoint means changing the URL in `.env` and adding a field map entry.
