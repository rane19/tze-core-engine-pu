# src/utils/load_handler.py
import logging
import os
import shutil
from datetime import datetime
from pathlib import Path

import pandas as pd

from src.utils.back_uptor import back_up_to_parquet
from src.utils.safe_io import atomic_write_parquet

log = logging.getLogger(__name__)


def archive_and_clear_source_files(validated_file_pool: list, archive_dir: Path):
    """
    Tier 5: Isolated Source File Archiving Gate.
    Organizes and cuts processed original files out of the update folder.
    """
    if not validated_file_pool:
        return

    log.info("📦 [STORAGE - TIER 5] Moving processed source files to chronological archive partitions...")
    # Same layout as the master / cancellation archives: ARCHIVE/YYYY/MM_Month/<name>_<timestamp>.<ext>
    # The timestamp keeps a re-dropped file with the same name from overwriting the earlier one,
    # so tools/rebuild_from_bronze.py can replay every file ever processed.
    now = datetime.now()
    partition = archive_dir / now.strftime("%Y") / now.strftime("%m_%B")
    partition.mkdir(parents=True, exist_ok=True)
    time_suffix = now.strftime("%Y%m%d_%H%M%S")

    # Uses the exact same files identified during the extraction step
    for f_path, _ in validated_file_pool:
        file_obj = Path(f_path)
        if file_obj.exists():
            target_destination = partition / f"{file_obj.stem}_{time_suffix}{file_obj.suffix}"

            # Transfer file and clear active inbox space
            shutil.copy2(file_obj, target_destination)
            os.remove(file_obj)
            log.info(f"  ↳ Archived: '{file_obj.name}' ➡️ 'ARCHIVE/{partition.parent.name}/{partition.name}/{target_destination.name}'")
            
    log.info("✅ [STORAGE - TIER 5] Inbound update drop-zone completely cleared.")

def execute_ultimate_storage_procedure(
    final_df: pd.DataFrame, 
    engine_type: str, 
    live_production_file: Path,
    vault_file: Path,
    validated_file_pool: list,
    archive_dir: Path
):
    """Tiers 2, 3, 4 & 5: Complete Multi-Engine Data & File Persistence Layer."""
    engine_key = engine_type.upper()
    log.info(f"\n💾 [STORAGE ENGINE] Executing persistence pipeline for stream: [{engine_key}]...")

    # --- TIER 2: Local Workstation Commit ---
    back_up_to_parquet(final_df, live_production_file)
    live_production_file.parent.mkdir(parents=True, exist_ok=True)
    atomic_write_parquet(final_df, live_production_file)   # temp file + swap: never half written
    log.info(f"✨ [STORAGE - TIER 2] Spend Model saved locally: {live_production_file.name}")

    # --- TIER 4: Network Vault Commit ---
    vault_file.parent.mkdir(parents=True, exist_ok=True)
    # 🚚 2. Use the OS to copy the completed local file to the network (Stable Network Transfer)
    try:
        shutil.copy2(live_production_file, vault_file)
        log.info(f"🔒 [STORAGE - TIER 4] Compliance file secured in Server VAULT: {vault_file.name}")
    except OSError as e:
        log.error(f"❌ [STORAGE ERROR] Failed to transfer file to Server VAULT: {e}")
    # --- TIER 5: Archive & Inbox Clearance ---
    archive_and_clear_source_files(validated_file_pool, archive_dir)