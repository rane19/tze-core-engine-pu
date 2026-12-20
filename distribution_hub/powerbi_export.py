# distribution_hub/powerbi_export.py
"""
Power BI star-schema export (separate from the Gold build).

Reads the Gold spend core parquet + the Silver category master and writes one fact table
and small dimension tables as parquet, so Power BI needs no "select columns / trim /
remove duplicates" steps in Power Query:

  ACTIVE  BI_DATA\\spend_core_engine                       <- Power BI connects here
  BACKUP  BI_DATA\\spend_core_engine_backup\\<timestamp>\\    previous export, newest N kept
  VAULT   network mirror of the latest export (disaster recovery)

Every dimension has exactly one row per key, and every key used in the fact exists in its
dimension (blank codes become "-"), so relationships are clean 1-to-many.
The date calendar is built inside Power BI; dim_period covers Year / Year-Month filters.
"""
import json
import logging
import shutil
import sys
from datetime import datetime
from pathlib import Path

import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.append(str(PROJECT_ROOT))

from src.engine.master_engine.category_master import build_dim_category
from src.utils.config_loader import ConfigHub
from src.utils.safe_io import (
    assert_files_not_locked,
    atomic_write_parquet,
    write_manifest,
)

log = logging.getLogger(__name__)

NO_VALUE = "-"
MANIFEST_NAME = "powerbi_export.manifest.json"
MONTH_NAMES = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]

# Code + name dimensions: (table, key column, name column). Latest name per code wins.
CODE_NAME_DIMS = [
    ("dim_supplier", "Supplier Code", "Supplier"),
    ("dim_project", "Project Code", "Project Code Desc"),
    ("dim_cost_center", "Cost Center", "Cost Center Desc"),
    ("dim_account", "Account Code", "Account Code Desc"),
]

# Value-only dimensions: (table, column). Columns in Gold sort_orders also get a "Sort Order".
VALUE_DIMS = [
    ("dim_int_ext", "INT/EXT"),
    ("dim_transaction_type", "Transaction Type"),
    ("dim_opex_capex", "OPEX/CAPEX"),
    ("dim_payment_term", "Payment Term"),
    ("dim_org", "Org Name"),
    ("dim_engine", "Engine Type"),
]

# Gold columns that live in a dimension instead of the fact
MOVED_TO_DIMS = ["Year", "Month", "Supplier", "Project Code Desc", "Cost Center Desc", "Account Code Desc"]

CATEGORY_LABELS = {
    "category_code": "Category Code",
    "domain": "Domain",
    "category_family": "Category Family",
    "sub_family": "Sub Family",
    "item_description": "Item Description",
    "source_system": "Source System",
    "spend_type": "Spend Type",
}

# Fact column -> (dimension table, dimension key). Used for the orphan check.
RELATIONSHIPS = (
    [(key, table, key) for table, key, _ in CODE_NAME_DIMS]
    + [(col, table, col) for table, col in VALUE_DIMS]
    + [("Year-Month", "dim_period", "Year-Month"), ("Category Code", "dim_category", "Category Code")]
)


# ------------------------------------------------------------------
# 1. Table builders (pure: DataFrame in -> DataFrame out)
# ------------------------------------------------------------------
def _clean(series: pd.Series) -> pd.Series:
    """Trim; NULL and blank become "-" so every fact row can join to a dimension row."""
    s = series.astype("string").str.strip()
    return s.mask(s.isna() | (s == ""), NO_VALUE).astype(str)


def build_code_name_dim(gold: pd.DataFrame, key: str, name: str) -> pd.DataFrame:
    df = pd.DataFrame({
        key: _clean(gold[key]),
        name: _clean(gold[name]),
        "_date": pd.to_datetime(gold["PO/AP Date"], errors="coerce"),
    })
    named = df[df[name] != NO_VALUE].sort_values("_date", kind="stable", na_position="first")
    dim = named.drop_duplicates(subset=key, keep="last")[[key, name]]
    no_name = sorted(set(df[key]) - set(dim[key]))
    dim = pd.concat([dim, pd.DataFrame({key: no_name, name: NO_VALUE})], ignore_index=True)
    return dim.sort_values(key).reset_index(drop=True)


def build_value_dim(gold: pd.DataFrame, col: str, sort_order: list | None = None) -> pd.DataFrame:
    values = sorted(set(_clean(gold[col])))
    if not sort_order:
        return pd.DataFrame({col: values})
    rank = {v: i + 1 for i, v in enumerate(sort_order)}
    order = [rank.get(v, len(rank) + 1) for v in values]
    return pd.DataFrame({col: values, "Sort Order": order}).sort_values(["Sort Order", col]).reset_index(drop=True)


def build_dim_period(gold: pd.DataFrame) -> pd.DataFrame:
    """One row per Year-Month ("2026-11"). Gold's own Month column is text ("Nov"), so parse Year-Month."""
    period = pd.DataFrame({"Year-Month": sorted(set(_clean(gold["Year-Month"])))})
    parts = period["Year-Month"].str.extract(r"^(\d{4})-(\d{2})$")
    valid = parts[0].notna()
    period["Year"] = pd.to_numeric(parts[0], errors="coerce").fillna(0).astype(int)
    period["Month"] = pd.to_numeric(parts[1], errors="coerce").fillna(0).astype(int)
    period["Month Name"] = period["Month"].map(lambda m: MONTH_NAMES[m - 1] if 1 <= m <= 12 else NO_VALUE)  # Nov
    period["Month-Year"] = (period["Month Name"] + "-" + (period["Year"] % 100).astype(str).str.zfill(2)).where(
        valid, NO_VALUE)                                                                                 # Nov-26
    period["Period Sort"] = period["Year"] * 100 + period["Month"]                                      # 202611
    return period.sort_values("Period Sort").reset_index(drop=True)


def build_fact(gold: pd.DataFrame) -> pd.DataFrame:
    fact = gold.drop(columns=MOVED_TO_DIMS)
    for col, _, _ in RELATIONSHIPS:
        fact[col] = _clean(fact[col])
    fact["PO/AP Date"] = pd.to_datetime(fact["PO/AP Date"], errors="coerce")
    for col in ("PO Amount", "AP Amount"):
        fact[col] = pd.to_numeric(fact[col], errors="coerce")
    return fact


def build_star_schema(gold: pd.DataFrame, category_master: pd.DataFrame,
                      category_rules: dict, sort_orders: dict) -> dict[str, pd.DataFrame]:
    tables = {"fact_spend": build_fact(gold)}
    for table, key, name in CODE_NAME_DIMS:
        tables[table] = build_code_name_dim(gold, key, name)
    for table, col in VALUE_DIMS:
        tables[table] = build_value_dim(gold, col, sort_orders.get(col))
    tables["dim_period"] = build_dim_period(gold)
    dim_category = build_dim_category(category_master, category_rules, extra_codes=gold["Category Code"].unique())
    tables["dim_category"] = dim_category.rename(columns=CATEGORY_LABELS)
    return tables


# ------------------------------------------------------------------
# 2. Checks before anything is written
# ------------------------------------------------------------------
def validate_star_schema(tables: dict[str, pd.DataFrame], gold: pd.DataFrame) -> None:
    fact = tables["fact_spend"]
    problems = []

    if len(fact) != len(gold):
        problems.append(f"fact rows {len(fact)} != Gold rows {len(gold)}")
    for col in ("PO Amount", "AP Amount"):
        fact_sum = round(float(fact[col].sum()), 2)
        gold_sum = round(float(pd.to_numeric(gold[col], errors="coerce").sum()), 2)
        if fact_sum != gold_sum:
            problems.append(f"{col} total {fact_sum} != Gold {gold_sum}")

    for fact_col, table, key in RELATIONSHIPS:
        dim_keys = tables[table][key]
        if dim_keys.duplicated().any():
            problems.append(f"{table} has duplicate keys: {dim_keys[dim_keys.duplicated()].head(5).tolist()}")
        orphans = set(fact[fact_col]) - set(dim_keys)
        if orphans:
            problems.append(f"fact '{fact_col}' values missing from {table}: {sorted(orphans)[:5]}")

    if problems:
        raise ValueError("❌ POWER BI EXPORT STOPPED (active folder untouched):\n  - " + "\n  - ".join(problems))


# ------------------------------------------------------------------
# 3. File handling: lock check -> backup -> write -> vault mirror
# ------------------------------------------------------------------
def _backup_active(active_dir: Path, backup_root: Path, file_names: list[str], retention: int) -> None:
    existing = [active_dir / n for n in file_names if (active_dir / n).exists()]
    if not existing:
        log.info("  ↳ [BACKUP] No previous export found. Nothing to back up.")
        return
    snap = backup_root / datetime.now().strftime("%Y%m%d_%H%M%S")
    snap.mkdir(parents=True, exist_ok=True)
    for f in existing:
        shutil.copy2(f, snap / f.name)
    log.info(f"  ↳ [BACKUP] Previous export saved to: {snap}")

    snapshots = sorted(p for p in backup_root.iterdir() if p.is_dir())
    for old in snapshots[:-retention] if retention > 0 else []:
        shutil.rmtree(old, ignore_errors=True)
        log.info(f"  ↳ [RETENTION] Removed old export backup: {old.name}")


def _mirror_to_vault(active_dir: Path, vault_dir: Path, file_names: list[str]) -> None:
    try:
        vault_dir.mkdir(parents=True, exist_ok=True)
        for n in file_names:
            shutil.copy2(active_dir / n, vault_dir / n)
        log.info(f"  ↳ [VAULT] Latest export mirrored to: {vault_dir}")
    except OSError as e:
        log.warning(f"  ⚠️ [WARN] Vault mirror failed ({e}). Active export is fine; rerun later to refresh the vault.")


# ------------------------------------------------------------------
# 4. Entry point
# ------------------------------------------------------------------
def run_powerbi_export() -> None:
    log.info("\n==================================================================")
    log.info("📊 [POWER BI EXPORT] BUILDING STAR SCHEMA FROM GOLD")
    log.info("==================================================================")
    config = ConfigHub.get_main_config()
    gold_schemas = ConfigHub.get_schema_config_gold()
    category_rules = ConfigHub.get_schema_config()["category_master_schema"]

    silver_root = Path(config['update_storage_layers']['silver']['project_root_path'])
    gold_root = Path(config['update_storage_layers']['gold']['project_root_path'])
    gold_meta = config['update_storage_layers']['gold']['engine_operation']['live_spend_core_model']
    gold_file = gold_root / gold_meta['folder'] / gold_meta['file_name']
    cat_meta = config['update_storage_layers']['silver']['engine_operation']['live_category_master']
    category_file = silver_root / cat_meta['folder'] / cat_meta['file_name']

    bi = config['distribution_layers']['powerbi']['spend_core_engine']
    bi_root = Path(bi['local_root_path'])
    active_dir = bi_root / bi['active_folder']
    backup_root = bi_root / bi['backup_folder']
    vault_dir = Path(bi['vault_root_path']) / bi['vault_folder']

    for f in (gold_file, category_file):
        if not f.exists():
            raise FileNotFoundError(f"❌ POWER BI EXPORT: missing input {f}. Run the Gold build first.")

    gold = pd.read_parquet(gold_file)
    category_master = pd.read_parquet(category_file)
    log.info(f"  ↳ Gold loaded: {len(gold)} rows")

    tables = build_star_schema(gold, category_master, category_rules,
                               gold_schemas['gold_harmonizer_schema']['sort_orders'])
    validate_star_schema(tables, gold)
    log.info("  ↳ [PASS] Row count, amount totals, unique keys and relationships checked.")

    file_names = [f"{t}.parquet" for t in tables] + [MANIFEST_NAME]
    assert_files_not_locked([active_dir / n for n in file_names], hint="close Power BI and retry")
    _backup_active(active_dir, backup_root, file_names, bi['backup_retention_count'])

    for table, df in tables.items():
        atomic_write_parquet(df, active_dir / f"{table}.parquet")

    gold_manifest_file = gold_file.with_suffix('.manifest.json')
    gold_manifest = json.loads(gold_manifest_file.read_text(encoding="utf-8")) if gold_manifest_file.exists() else {}
    write_manifest({
        "exported_at": datetime.now().isoformat(timespec="seconds"),
        "gold_model_version": gold_manifest.get("model_version", "unknown"),
        "gold_built_at": gold_manifest.get("built_at", "unknown"),
        "row_counts": {t: len(df) for t, df in tables.items()},
        "amount_totals": {c: round(float(tables["fact_spend"][c].sum()), 2) for c in ("PO Amount", "AP Amount")},
        "relationships": [f"fact_spend[{c}] -> {t}[{k}]" for c, t, k in RELATIONSHIPS],
    }, active_dir / MANIFEST_NAME)
    log.info(f"✨ [SUCCESS] {len(tables)} tables written to: {active_dir}")
    for table, df in tables.items():
        log.info(f"     {table:<22} {len(df):>10,} rows")

    _mirror_to_vault(active_dir, vault_dir, file_names)
    log.info("==================================================================\n")


if __name__ == "__main__":
    from src.utils.logger import log_run

    with log_run("powerbi_export"):
        run_powerbi_export()
