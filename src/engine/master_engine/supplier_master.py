# src/engine/master_engine/supplier_master.py
import logging
import sys
from pathlib import Path

# Automatically find the project root and add it to Python's search path
sys.path.append(str(Path(__file__).resolve().parents[3]))

import os
import shutil
from datetime import datetime

import pandas as pd

from src.utils.back_uptor import back_up_to_parquet
from src.utils.config_loader import ConfigHub
from src.utils.validators import get_engine_source_files, process_and_validate_file_pool

log = logging.getLogger(__name__)


def run_supplier_master_load_update() -> pd.DataFrame:
    log.info("\n==================================================================")
    log.info("🏢 [SUPPLIER MASTER] INITIATING MASTER PROFILE PROCESSING SEQUENCE")
    log.info("==================================================================")
    
    # 1. Pull dynamic path and schema configurations from your YAML files
    config = ConfigHub.get_main_config()
    schemas = ConfigHub.get_schema_config()
    
    # Resolve absolute Base Anchors from your top-level environment block
    server_root = Path(config['environments']['internal_server_procure'])
    silver_root = Path(config['update_storage_layers']['silver']['project_root_path'])
    silver_valut_root = Path(config['cold_storage_layers']['silver']['project_root_path'])

    # Combine the UNC network drive with your newly cleaned relative sub-path strings
    bronze_path = server_root / config['update_storage_layers']['bronze']['supplier_master_path']
    
    # Target file details from your engine operation configurations (Silver Layer Local)
    target_meta = config['update_storage_layers']['silver']['engine_operation']['live_supplier_master']
    live_master_file = silver_root / target_meta['folder'] / target_meta['file_name']
    supplier_master_vault = silver_valut_root / config['cold_storage_layers']['silver']['master']['supplier_master_vault'] 
    supplier_master_vault_file =  supplier_master_vault / target_meta['file_name']

    # Load schema configuration blocks exactly as defined
    pattern = schemas['supplier_master_schema']['file_pattern']
    mapping = schemas['supplier_master_schema']['column_mapping']
    
    # 2. Scan drop-zone using flexible empty-state tracking (allow_empty=True)
    raw_updates = get_engine_source_files(bronze_path, pattern, allow_empty=True)
    
    # 3. EVALUATION SWITCH: Fall back smoothly to live master if no new files exist
    if not raw_updates:
        log.info("  ↳ [SKIP] No new supplier update files found in drop-zone.")
        if live_master_file.exists():
            log.info(f"  ↳ [LOAD] Extracting existing active profile: {live_master_file.name}")
            return pd.read_parquet(live_master_file) # live_supplier_master = pd.read_parquet(live_master_file)
        else:
            raise FileNotFoundError(
                f"❌ CRITICAL STOP: Operational master file is completely missing!\n"
                f"Please place the initial master database snapshot here: {live_master_file}"
            )

    # 4. Process structural safety checks (Empty size validation and Unicode signatures)
    log.info(f"  ↳ [PROCESS] Detected {len(raw_updates)} raw master segments awaiting ingestion.")
    validated_updates = process_and_validate_file_pool(raw_updates)
    log.info("  ↳ [PASS] All update files cleared physical format validations.")
    
    # Read, map headers to English, and select the correct schema subset on the fly
    update_df = pd.concat(
        (
            pd.read_csv(f, engine="python", encoding=enc)
            .rename(columns=mapping)[list(mapping.values())]
            for f, enc in validated_updates
        ),
        ignore_index=True
    )
    
    # 5. EXECUTE BACKUP ROUTINE & GLOBAL MATRIX DEDUPLICATION (R unique() Equivalent)
    if live_master_file.exists():
        log.info("  ↳ [BACKUP] Snapshotting current master before merge operation...")
        live_df = pd.read_parquet(live_master_file)
        
        # Save snapshot using a structured runtime timestamp
        back_up_to_parquet(live_df,supplier_master_vault_file)
        
        # Combine historical records with new update rows
        log.info("  ↳ [CONSOLIDATE] Performing global row-by-row matrix deduplication...")
        combined_df = pd.concat([live_df, update_df], ignore_index=True)
        
        # Global matrix check matching your old R unique() function across all cells
        final_master_df = combined_df.drop_duplicates().reset_index(drop=True)
    else:
        log.info("  ↳ [INITIALIZE] Creating brand new live supplier master instance...")
        final_master_df = update_df.drop_duplicates().reset_index(drop=True)
        
    # Commit clean master out to the local Silver operation directory
    live_master_file.parent.mkdir(parents=True, exist_ok=True)
    final_master_df.to_parquet(live_master_file)
    log.info(f"✨ [SUCCESS] 1-Consolidated Master Base saved to: {live_master_file}")
    supplier_master_vault_file.parent.mkdir(parents=True, exist_ok=True)
    final_master_df.to_parquet(supplier_master_vault_file)
    log.info(f"✨ [SUCCESS] 2-Consolidated Master Base saved to vault: {supplier_master_vault_file}")
    
    # 6. CHRONOLOGICAL PARTITION ARCHIVING TO LONG-TERM BACKUP NETWORK DRIVE
    log.info("\n📦 [ARCHIVE] Moving processed source files to permanent chronological partitions...")
    current_time = datetime.now()
    year_folder = current_time.strftime("%Y")
    month_folder = current_time.strftime("%m_%B")  # Format returns: "06_June"
    time_suffix = current_time.strftime("%Y%m%d_%H%M%S")
    
    # Read your archive folder path out of YAML dynamically
    archive_base_str = config['archive_storage_layers']['bronze']['supplier_master_archive_path']
    
    # Anchor partition cleanly onto the active internal server root drive link
    archive_root = server_root / archive_base_str / year_folder / month_folder
    archive_root.mkdir(parents=True, exist_ok=True)
    
    for f_path, _ in validated_updates:
        # Prevent collisions by appending runtime metadata onto the filename
        unique_archive_name = f"{f_path.stem}_{time_suffix}{f_path.suffix}"
        target_destination = archive_root / unique_archive_name
        
        # Transfer file properties and clear active inbox space
        shutil.copy2(f_path, target_destination)
        os.remove(f_path)
        log.info(f"  ↳ Archived: '{f_path.name}' ➡️ 'ARCHIVE/{year_folder}/{month_folder}/{unique_archive_name}'")
        
    log.info("✅ [CLEAN] Inbound update drop-zone completely cleared.")
    log.info("==================================================================\n")
    
    return final_master_df

if __name__ == "__main__":
    from src.utils.logger import log_run

    with log_run("supplier_master"):
        run_supplier_master_load_update()