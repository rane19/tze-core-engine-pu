# src/engine/epo_engine/transform/cancellation_ingestor.py
import logging
import os
import shutil
from datetime import datetime
from pathlib import Path

import pandas as pd

from src.utils.config_loader import ConfigHub
from src.utils.validators import get_engine_source_files, process_and_validate_file_pool

log = logging.getLogger(__name__)


def run_po_cancellation_delta_ingest() -> tuple[pd.DataFrame, bool]:
    log.info("\n==================================================================")
    log.info("🔒 [ERP CANCELLATION] RUNNING OVERLAPPING DELTA INGESTION")
    log.info("==================================================================")
    
    # 1. Pull dynamic path and schema configurations from YAML
    config = ConfigHub.get_main_config()
    schemas = ConfigHub.get_schema_config()
    
    server_root = Path(config['environments']['internal_server_procure'])
    silver_root = Path(config['update_storage_layers']['silver']['project_root_path'])

    # Get path coordinate from update storage configuration
    bronze_path = server_root / config['update_storage_layers']['bronze']['po_cancellation_path']
    
    # --- DYNAMIC CONFIG RESOLUTION (No Hardcoded Paths) ---
    # Pull metadata dynamically from your main configuration file
    target_meta = config['update_storage_layers']['silver']['engine_operation']['live_po_cancellation']
    target_folder = silver_root / target_meta['folder']
    target_file = target_folder / target_meta['file_name']
    
    # Schema mappings and file pattern matching
    pattern = schemas['po_cancellation_dataset_schema']['file_pattern']
    mapping = schemas['po_cancellation_dataset_schema']['column_mapping']
    
    # 2. Scan drop-zone using flexible empty-state tracking (allow_empty=True)
    raw_updates = get_engine_source_files(bronze_path, pattern, allow_empty=True)

    # Create tracking flag
    has_new_files = len(raw_updates) > 0

    # 3. If no new updates, fall back safely to existing database
    if not has_new_files:
        log.info("  ↳ [SKIP] No new ERP cancellation files found in drop-zone.")
        if target_file.exists():
            return pd.read_parquet(target_file) , False
        else:
            log.info("  ↳ [INIT] No existing history. Generating a clean blank DataFrame structure...")
            return pd.DataFrame(columns=list(mapping.values())), False

    # 4. Physical file structure and formatting validation
    log.info(f"  ↳ [PROCESS] Detected {len(raw_updates)} raw cancellation segments awaiting ingestion.")
    validated_updates = process_and_validate_file_pool(raw_updates)
    log.info("  ↳ [PASS] All update files cleared physical format validations.")
    
    # 5. Ingest raw CSV files, map column headers, and concatenate on the fly
    new_delta_df = pd.concat(
        (
            pd.read_csv(f, engine="python", encoding=enc)
            .rename(columns=mapping)[list(mapping.values())]
            for f, enc in validated_updates
        ),
        ignore_index=True
    )
    
    # Ensure types match safely
    new_delta_df['line_number'] = new_delta_df['line_number'].astype(str).str.strip()
    new_delta_df['po_number_header'] = new_delta_df['po_number_header'].astype(str).str.strip()
    
    # 6. Merge with history & drop duplicates (keep the newest/last record of overlapping keys)
    if target_file.exists():
        log.info("  ↳ [MERGE] Overlapping matches found. Consolidating datasets...")
        historical_df = pd.read_parquet(target_file)
        historical_df['line_number'] = historical_df['line_number'].astype(str).str.strip()
        historical_df['po_number_header'] = historical_df['po_number_header'].astype(str).str.strip()
        
        combined_df = pd.concat([historical_df, new_delta_df], ignore_index=True)
        final_history_df = combined_df.drop_duplicates(
            subset=['po_number_header', 'line_number'], 
            keep='last'
        ).reset_index(drop=True)
    else:
        log.info("  ↳ [INITIALIZE] Writing primary cancellation history file...")
        final_history_df = new_delta_df.drop_duplicates(
            subset=['po_number_header', 'line_number'], 
            keep='last'
        ).reset_index(drop=True)
        
    # Write to local Silver operation folder
    target_folder.mkdir(parents=True, exist_ok=True)
    final_history_df.to_parquet(target_file)
    log.info(f"✨ [SUCCESS] Consolidated database saved: {target_file}")
    
    # 7. Permanent Chronological Partition Archiving
    log.info("\n📦 [ARCHIVE] Moving processed source files to permanent chronological partitions...")
    current_time = datetime.now()
    year_folder = current_time.strftime("%Y")
    month_folder = current_time.strftime("%m_%B")
    time_suffix = current_time.strftime("%Y%m%d_%H%M%S")
    
    archive_base_str = config['archive_storage_layers']['bronze']['po_cancellation_archive_path']
    archive_root = server_root / archive_base_str / year_folder / month_folder
    archive_root.mkdir(parents=True, exist_ok=True)
    
    for f_path, _ in validated_updates:
        unique_archive_name = f"{f_path.stem}_{time_suffix}{f_path.suffix}"
        target_destination = archive_root / unique_archive_name
        
        shutil.copy2(f_path, target_destination)
        os.remove(f_path)
        log.info(f"  ↳ Archived: '{f_path.name}' ➡️ 'ARCHIVE/{year_folder}/{month_folder}/{unique_archive_name}'")
        
    log.info("✅ [CLEAN] Inbound update drop-zone completely cleared.")
    log.info("==================================================================\n")
    
    return final_history_df, True