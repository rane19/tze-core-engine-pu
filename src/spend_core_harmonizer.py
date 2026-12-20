# src/spend_core_harmonizer.py
import logging
import sys
from pathlib import Path

import duckdb
import pandas as pd

# Set project root to 1 level up (since this file is inside 'src/')
PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.append(str(PROJECT_ROOT))

from src.engine.epo_engine.epo_runner import (
    execute_daily_spend_pipeline as run_epo_engine,
)

# Import standalone engine runners
from src.engine.gl_engine.gl_runner import execute_daily_spend_pipeline as run_gl_engine
from src.engine.master_engine.category_master import (
    category_master_update_pending,
    run_category_master_load_update,
)
from src.utils.config_loader import ConfigHub
from src.utils.gold_rules import (
    derive_category_code,
    find_unmapped_codes,
    normalize_material_code,
    report_malformed_codes,
    validate_category_code,
)
from src.utils.safe_io import (
    atomic_write_parquet,
    build_gold_manifest,
    snapshot_gold_before_rebuild,
    write_manifest,
)
from src.utils.validators import get_engine_source_files

log = logging.getLogger(__name__)


def check_for_updates_and_run_engines() -> bool:
    """Smartly triggers engines only if new raw files exist in the UPDATE drop-zones."""
    config = ConfigHub.get_main_config()
    schemas = ConfigHub.get_schema_config()
    server_root = Path(config['environments']['internal_server_procure'])

    # 🛡️ THE GATEKEEPER FLAG
    updates_processed = False

    log.info("\n==================================================================")
    log.info("📡 [ORCHESTRATOR] SCANNING DROP-ZONES FOR NEW OPERATIONAL DATA")
    log.info("==================================================================")
    
    # 1. Check GL Drop-zone
    gl_inbound = server_root / config['update_storage_layers']['bronze']['gl_path']
    gl_pattern = schemas['gl_dataset_schema']['file_pattern']
    gl_files = get_engine_source_files(gl_inbound, gl_pattern, allow_empty=True)
    
    if len(gl_files) > 0:
        log.info(f"  ↳ [TRIGGER] Found {len(gl_files)} new GL file(s). Executing General Ledger Engine...")
        run_gl_engine()
        updates_processed = True
    else:
        log.info("  ↳ [SKIP] GL drop-zone is empty. Preserving existing Silver GL model.")

    # 2. Check EPO Drop-zone
    epo_inbound = server_root / config['update_storage_layers']['bronze']['epo_path']
    epo_pattern = schemas['epo_dataset_schema']['file_pattern']
    epo_files = get_engine_source_files(epo_inbound, epo_pattern, allow_empty=True)
    
    if len(epo_files) > 0:
        log.info(f"  ↳ [TRIGGER] Found {len(epo_files)} new EPO file(s). Executing Purchase Order Engine...")
        run_epo_engine()
        updates_processed = True
    else:
        log.info("  ↳ [SKIP] EPO drop-zone is empty. Preserving existing Silver EPO model.")

    # 3. Check Category master drop-zone (processed inside the Gold build)
    if category_master_update_pending():
        log.info("  ↳ [TRIGGER] New category master file found. Gold will be rebuilt with the new taxonomy.")
        updates_processed = True
    else:
        log.info("  ↳ [SKIP] Category master drop-zone is empty. Keeping current taxonomy.")

    return updates_processed


def sync_gold_duckdb(gold_duckdb_path: Path, gold_df: pd.DataFrame) -> None:
    """Replaces the spend_core_db table. Analysts build their own views/JOINs on top of it."""
    gold_duckdb_path.parent.mkdir(parents=True, exist_ok=True)
    conn = duckdb.connect(str(gold_duckdb_path))
    try:
        conn.register('gold_view', gold_df)
        conn.execute("""CREATE OR REPLACE TABLE spend_core_db AS
            SELECT
                * REPLACE (
                CAST( "PO/AP Date" AS DATE) AS "PO/AP Date",
                CAST( "Year" AS INTEGER) AS "Year"
            )
            FROM gold_view""")
        log.info(f"🦆 [SUCCESS] Gold DuckDB Warehouse synchronized: {gold_duckdb_path.name}")
    finally:
        conn.close()


def build_gold_layer_harmonization():
    """Merges GL and EPO Silver models into the Gold Spend Core Model using YAML mapping."""
    log.info("\n==================================================================")
    log.info("🥇 [GOLD HARMONIZER] COMPILING FINAL SPEND CORE MODEL")
    log.info("==================================================================")

    config = ConfigHub.get_main_config()
    gold_schemas = ConfigHub.get_schema_config_gold()
    category_rules_master = ConfigHub.get_schema_config()["category_master_schema"]
    model_version = gold_schemas["model_version"]

    silver_root = Path(config['update_storage_layers']['silver']['project_root_path'])
    gold_root = Path(config['update_storage_layers']['gold']['project_root_path'])
    silver_ops = config['update_storage_layers']['silver']['engine_operation']

    # Locate Silver Files
    epo_meta = silver_ops['live_epo_spend_model']
    gl_meta = silver_ops['live_gl_spend_model']
    live_epo_file = silver_root / epo_meta['folder'] / epo_meta['file_name']
    live_gl_file = silver_root / gl_meta['folder'] / gl_meta['file_name']

    # Load Mapping Schemas
    gold_rules = gold_schemas['gold_harmonizer_schema']
    final_cols = gold_rules['final_columns'].copy()
    epo_map = gold_rules['epo_to_gold_mapping']
    gl_map = gold_rules['gl_to_gold_mapping']
    cat_rules = gold_schemas['category_code_rules']

    # 0. Category master (processes a newly dropped taxonomy file if present)
    category_master_df = run_category_master_load_update()

    # 1. Load and Map EPO Model
    log.info("  ↳ Mapping EPO schema to Gold standard...")
    if live_epo_file.exists():
        epo_df = pd.read_parquet(live_epo_file)
        epo_df = epo_df.rename(columns=epo_map)
        epo_df['Engine Type'] = "EPO"

        # 🛡️ EARLY SUBSET: Keep only columns that belong in the final Gold output
        epo_keep_cols = [c for c in final_cols if c in epo_df.columns]
        epo_df = epo_df[epo_keep_cols]
    else:
        epo_df = pd.DataFrame()

    # 2. Load and Map GL Model
    log.info("  ↳ Mapping GL schema to Gold standard...")
    if live_gl_file.exists():
        gl_df = pd.read_parquet(live_gl_file)
        gl_df = gl_df.rename(columns=gl_map)
        gl_df['Engine Type'] = "GL"

        # 🛡️ EARLY SUBSET: Keep only columns that belong in the final Gold output
        gl_keep_cols = [c for c in final_cols if c in gl_df.columns]
        gl_df = gl_df[gl_keep_cols]
    else:
        gl_df = pd.DataFrame()

    # 3. Stack Datasets
    log.info("  ↳ Stacking engines into unified dimensional model...")
    gold_df = pd.concat([epo_df, gl_df], ignore_index=True)
    del epo_df, gl_df

    gold_df = gold_df.reindex(columns=final_cols)

    # 3.5 HUMAN-READABLE BUSINESS SORTING (orders live in schema_config_gold.yaml)
    log.info("  ↳ Applying human-readable business sorting hierarchies...")
    sort_orders = gold_rules['sort_orders']
    for col, order in sort_orders.items():
        gold_df[col] = pd.Categorical(gold_df[col], categories=order, ordered=True)

    gold_df = gold_df.sort_values(
        by=['INT/EXT', 'PO/AP Date', 'Transaction Type', 'OPEX/CAPEX'],
        ascending=[True, False, True, True]
    ).reset_index(drop=True)

    # 3.6 🛡️ PRE-STRING SAFEGUARD: Prevent Silent Categorical Wipes
    log.info("  ↳ Auditing categorical integrity...")
    for col in sort_orders:
        invalid_mask = gold_df[col].isna()

        if invalid_mask.any():
            corrupted_count = invalid_mask.sum()
            corrupted_sample = gold_df.loc[invalid_mask, ['Engine Type', 'PO/AP Date']].head(5).to_dict(orient='records')

            raise ValueError(
                f"\n❌ CRITICAL HARMONIZATION FAILURE: '{col}' contains {corrupted_count} wiped/invalid values!\n"
                f"Root Cause: A value reached the Harmonizer that is NOT listed in sort_orders (schema_config_gold.yaml).\n"
                f"Corrupted samples: {corrupted_sample}"
            )
        gold_df[col] = gold_df[col].astype(str)

    # 3.7 MATERIAL CODE -> CATEGORY CODE (legacy ORI_MATERIAL_CODE successor)
    log.info("  ↳ Deriving Category Code from Material Code...")
    gold_df['Material Code'] = normalize_material_code(gold_df['Material Code'])
    gold_df = derive_category_code(gold_df, cat_rules)
    validate_category_code(gold_df, cat_rules)

    malformed = report_malformed_codes(gold_df, cat_rules)
    if not malformed.empty:
        log.warning(f"  ⚠️ [WARN] {int(malformed.sum())} rows have HC/AC-like codes with an invalid format "
              f"(set to '-'). Top: {malformed.head(10).to_dict()}")

    master_key = category_rules_master['key_column']
    unmapped = find_unmapped_codes(gold_df, cat_rules, set(category_master_df[master_key]))
    if not unmapped.empty:
        log.warning(f"  ⚠️ [WARN] {len(unmapped)} Category Codes ({int(unmapped.sum())} rows) are not in the "
              f"category master. Top: {unmapped.head(10).to_dict()}")
    log.info(f"  ↳ Category Code mix: {gold_df['Category Code'].str[:2].replace({'ga': 'gas-sourcing'}).value_counts().to_dict()}")
    gold_df = gold_df[final_cols]

    # 4. Storage Protocols
    gold_meta = config['update_storage_layers']['gold']['engine_operation']['live_spend_core_model']
    gold_parquet_path = gold_root / gold_meta['folder'] / gold_meta['file_name']
    gold_manifest_path = gold_parquet_path.with_suffix('.manifest.json')

    gold_db_meta = config['update_storage_layers']['gold']['engine_operation']['live_query_spend_core']
    gold_duckdb_path = gold_root / gold_db_meta['folder'] / gold_db_meta['file_name']

    archive_meta = config['update_storage_layers']['gold']['gold_archive']

    # 4.1 Audit snapshot of the previous Gold build
    snapshot_gold_before_rebuild(
        [gold_parquet_path, gold_manifest_path, gold_duckdb_path],
        archive_root=gold_root / archive_meta['folder'],
        retention_count=archive_meta['retention_count'],
    )

    # 4.2 Save Parquet (atomic) + manifest
    atomic_write_parquet(gold_df, gold_parquet_path)
    manifest = build_gold_manifest(gold_df, model_version)
    write_manifest(manifest, gold_manifest_path)
    log.info(f"✨ [SUCCESS] Gold Parquet Model compiled: {gold_parquet_path.name} "
          f"({manifest['row_count']} rows, model {model_version}, commit {manifest['git_commit']})")

    # 4.3 Synchronize DuckDB (spend_core_db only)
    sync_gold_duckdb(gold_duckdb_path, gold_df)


def execute_master_harmonization_pipeline():
    """Main Orchestration entry point."""
    log.info("==================================================================")
    log.info("🚀 [MASTER ORCHESTRATOR] INITIALIZING FULL SPEND CORE PIPELINE")
    log.info("==================================================================")
    
    # Step 1: Smart-trigger Silver Engines and capture the boolean flag
    any_updates = check_for_updates_and_run_engines()
    
    # Step 2: Harmonize into Gold Layer ONLY if new data was processed
    if any_updates:
        build_gold_layer_harmonization()
    else:
        log.info("\n⏭️ [BYPASS] Zero new operational files found across all engines.")
        log.info("             Gold Harmonization skipped to conserve system resources.")
    
    log.info("\n🏁 [MASTER ORCHESTRATOR] Complete pipeline run finished successfully.")
    log.info("==================================================================\n")

if __name__ == "__main__":
    from src.utils.logger import log_run

    # .bat menu [1] = full pipeline; menu [4] = --gold-only (Silver -> Gold, no raw data needed)
    if "--gold-only" in sys.argv:
        with log_run("gold_harmonizer"):
            build_gold_layer_harmonization()
    else:
        with log_run("daily_pipeline"):
            execute_master_harmonization_pipeline()
