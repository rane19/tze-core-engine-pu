# src/engine/master_engine/category_master.py
"""
Category master (merged Orion HC... + Vega AC... taxonomy).

Operating model (differs from supplier / project masters on purpose):
  * The taxonomy almost never changes. Operations merge a new full file and drop ONE csv
    into MASTER\\CATEGORY\\UPDATE.
  * REPLACE-ON-DROP: the new file fully replaces the live master. No incremental merge.
    The previous master is backed up first, the csv is archived with a timestamp.
  * No file in the drop-zone -> the live silver master is loaded as-is.
"""
import logging
import sys
from pathlib import Path

sys.path.append(str(Path(__file__).resolve().parents[3]))

import os
import shutil
from datetime import datetime

import pandas as pd

from src.utils.back_uptor import back_up_to_parquet
from src.utils.config_loader import ConfigHub
from src.utils.safe_io import atomic_write_parquet
from src.utils.validators import get_engine_source_files, process_and_validate_file_pool

log = logging.getLogger(__name__)


def validate_category_master(raw_df: pd.DataFrame, rules: dict) -> pd.DataFrame:
    """Renames, trims and validates a raw category master. Raises on any integrity problem."""
    mapping = rules["column_mapping"]
    missing = [c for c in mapping if c not in raw_df.columns]
    if missing:
        raise ValueError(f"❌ CATEGORY MASTER: missing source columns {missing}. Found: {list(raw_df.columns)}")

    df = raw_df.rename(columns=mapping)[list(mapping.values())].copy()
    df = df.apply(lambda s: s.astype("string").str.strip().fillna(""))
    key = rules["key_column"]

    # 1. No blank values outside the declared nullable columns
    required = [c for c in df.columns if c not in rules.get("nullable_columns", [])]
    blanks = {c: int((df[c] == "").sum()) for c in required if (df[c] == "").any()}
    if blanks:
        raise ValueError(f"❌ CATEGORY MASTER: blank values in required columns {blanks}")

    # 2. Code format
    bad_fmt = df.loc[~df[key].str.match(rules["code_regex"]), key].tolist()
    if bad_fmt:
        raise ValueError(f"❌ CATEGORY MASTER: {len(bad_fmt)} codes break pattern {rules['code_regex']}: {bad_fmt[:10]}")

    # 3. Unique key (a duplicate would multiply spend rows on every JOIN)
    dups = df.loc[df[key].duplicated(keep=False), key].unique().tolist()
    if dups:
        raise ValueError(f"❌ CATEGORY MASTER: duplicate codes {dups[:20]}")

    # 4. Prefix must agree with source system (HC <-> Orion, AC <-> Vega)
    prefix_map = rules["source_prefix_map"]
    unknown_src = sorted(set(df["source_system"]) - set(prefix_map))
    if unknown_src:
        raise ValueError(f"❌ CATEGORY MASTER: unknown source_system values {unknown_src}")
    expected_prefix = df["source_system"].map(prefix_map)
    mismatch = df.loc[df[key].str[:2] != expected_prefix, [key, "source_system"]]
    if not mismatch.empty:
        raise ValueError(f"❌ CATEGORY MASTER: code prefix vs source_system mismatch:\n{mismatch.head(10)}")

    # 5. Spend type domain
    bad_type = sorted(set(df["spend_type"]) - set(rules["allowed_spend_type"]))
    if bad_type:
        raise ValueError(f"❌ CATEGORY MASTER: unexpected spend_type values {bad_type}")

    return df.astype(str).reset_index(drop=True)


def build_dim_category(master_df: pd.DataFrame, rules: dict, extra_codes=()) -> pd.DataFrame:
    """
    Dimension for DuckDB / Power BI = master + member rows ("-", "gas-sourcing")
    + one UNMAPPED row per spend code missing from the master (keeps referential integrity).
    """
    key = rules["key_column"]
    parts = [master_df, pd.DataFrame(rules["member_rows"])]
    known = set(master_df[key]) | {r[key] for r in rules["member_rows"]}
    unmapped = sorted(set(extra_codes) - known)
    if unmapped:
        parts.append(pd.DataFrame([{key: c, **rules["unmapped_member"]} for c in unmapped]))
    dim = pd.concat(parts, ignore_index=True)[master_df.columns.tolist()]
    if dim[key].duplicated().any():
        raise ValueError("❌ dim_category ended with duplicate keys. Check member_rows in schema_config.yaml.")
    return dim.astype(str)


def _resolve_paths(config: dict) -> dict:
    server_root = Path(config["environments"]["internal_server_procure"])
    silver_root = Path(config["update_storage_layers"]["silver"]["project_root_path"])
    vault_root = Path(config["cold_storage_layers"]["silver"]["project_root_path"])
    meta = config["update_storage_layers"]["silver"]["engine_operation"]["live_category_master"]
    return {
        "server_root": server_root,
        "bronze": server_root / config["update_storage_layers"]["bronze"]["category_master_path"],
        "archive": server_root / config["archive_storage_layers"]["bronze"]["category_master_archive_path"],
        "live": silver_root / meta["folder"] / meta["file_name"],
        "vault": vault_root / config["cold_storage_layers"]["silver"]["master"]["category_master_vault"] / meta["file_name"],
    }


def category_master_update_pending() -> bool:
    """True if operations dropped a new category master csv (used by the orchestrator)."""
    config = ConfigHub.get_main_config()
    rules = ConfigHub.get_schema_config()["category_master_schema"]
    paths = _resolve_paths(config)
    return bool(get_engine_source_files(paths["bronze"], rules["file_pattern"], allow_empty=True))


def run_category_master_load_update() -> pd.DataFrame:
    log.info("\n==================================================================")
    log.info("🏷️  [CATEGORY MASTER] LOADING ORION + VEGA TAXONOMY")
    log.info("==================================================================")
    config = ConfigHub.get_main_config()
    rules = ConfigHub.get_schema_config()["category_master_schema"]
    paths = _resolve_paths(config)

    raw_updates = get_engine_source_files(paths["bronze"], rules["file_pattern"], allow_empty=True)

    if not raw_updates:
        if paths["live"].exists():
            log.info(f"  ↳ [LOAD] No new taxonomy dropped. Using live master: {paths['live'].name}")
            return pd.read_parquet(paths["live"])
        raise FileNotFoundError(
            "❌ CRITICAL STOP: category master is missing.\n"
            f"Drop the merged category csv into: {paths['bronze']}"
        )

    if len(raw_updates) > 1:
        raise ValueError(
            f"❌ CATEGORY MASTER: {len(raw_updates)} csv files found in {paths['bronze']}.\n"
            "Replace-on-drop expects ONE merged file (Orion + Vega). Merge them and retry."
        )

    [(src_file, enc)] = process_and_validate_file_pool(raw_updates)
    log.info(f"  ↳ [PROCESS] Validating new taxonomy file: {src_file.name} ({enc})")
    raw_df = pd.read_csv(src_file, dtype=str, keep_default_na=False, encoding=enc)
    master_df = validate_category_master(raw_df, rules)
    counts = master_df["source_system"].value_counts().to_dict()
    log.info(f"  ↳ [PASS] {len(master_df)} codes validated {counts}")

    if paths["live"].exists():
        log.info("  ↳ [BACKUP] Snapshotting the outgoing master before replacement...")
        back_up_to_parquet(pd.read_parquet(paths["live"]), paths["vault"])

    atomic_write_parquet(master_df, paths["live"])
    log.info(f"✨ [SUCCESS] 1-Category master replaced: {paths['live']}")
    atomic_write_parquet(master_df, paths["vault"])
    log.info(f"✨ [SUCCESS] 2-Category master saved to vault: {paths['vault']}")

    now = datetime.now()
    archive_dir = paths["archive"] / now.strftime("%Y") / now.strftime("%m_%B")
    archive_dir.mkdir(parents=True, exist_ok=True)
    target = archive_dir / f"{src_file.stem}_{now.strftime('%Y%m%d_%H%M%S')}{src_file.suffix}"
    shutil.copy2(src_file, target)
    os.remove(src_file)
    log.info(f"  ↳ [ARCHIVE] '{src_file.name}' ➡️ {target}")
    log.info("==================================================================\n")
    return master_df


if __name__ == "__main__":
    from src.utils.logger import log_run

    with log_run("category_master"):
        run_category_master_load_update()
