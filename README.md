# Spend Core Engine

A procurement spend data pipeline. It turns two raw ERP exports, **purchase orders (EPO)** and
**general ledger / accounts payable (GL)**, into one audited spend model for analysts
(DuckDB, Parquet) and for Power BI (a star schema).

> This is a public portfolio copy of a production pipeline. System names, server paths,
> entity codes, supplier codes and business-rule values are **mocked**. No company data is included.

Python 3.13 · pandas · DuckDB · PyArrow · YAML configuration · pytest · GitHub Actions · Docker

## Architecture (medallion)

```text
BRONZE   raw drops (EPO .xlsx, GL .csv, supplier / project / category masters, PO cancellations)
           processed files moved to ARCHIVE/YYYY/MM_Month/
   │
SILVER   one Parquet model per source: incremental upsert, deduplication, cleansing,
           master-data lookups, confidentiality filters, retroactive cancellation zero-out
   │
GOLD     EPO + GL harmonized into one schema -> spend_core_model.parquet + DuckDB
           validated, versioned, snapshot taken before every rebuild
   │
POWER BI fact_spend + dimension tables (Parquet), with sort orders and orphan-key checks
```

## Engineering highlights

- **Config-driven rules**: paths and business rules live in `config/*.yaml`, not in Python.
- **Incremental and full rebuild**: daily incremental updates; `tools/rebuild_from_bronze.py`
  replays the Bronze archive in a staging area, reconciles, then promotes (with rollback)
  when the Gold schema changes.
- **Safe I/O**: atomic writes, file-lock checks, timestamped archives, Gold snapshots + manifest.
- **Data quality**: schema validation, never-NULL derived columns, layered category-code rules.
- **Privacy by design**: personal fields stay in Silver and are joined by surrogate key only when needed.
- **CI**: Ruff lint + pytest on every push, and the test suite also runs inside a Docker image.

## Layout

```text
src/engine/        epo_engine · gl_engine · master_engine (extract -> transform -> load)
src/utils/         upsert, safe I/O, validators, gold rules, logging, backups
src/spend_core_harmonizer.py   Silver -> Gold orchestrator
distribution_hub/  Power BI star-schema export
tools/             rebuild from Bronze archive
config/            main_config.yaml (paths) · schema_config*.yaml (business rules)
test/              unit and end-to-end tests
```

## Run the tests

```bash
pip install -r requirements.txt
pytest -q
# or, clean-room:
docker build -t spend-core . && docker run --rm spend-core
```
