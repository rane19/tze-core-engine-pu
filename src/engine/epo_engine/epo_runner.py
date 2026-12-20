# src/epo_runner.py
import logging
import sys
from pathlib import Path

import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[3]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.append(str(PROJECT_ROOT))

# Engine Extraction and Modular Processing Steps
from src.engine.epo_engine.extract.extract_epo import run_epo_extraction
from src.engine.epo_engine.transform.cancellation_ingestor import (
    run_po_cancellation_delta_ingest,
)
from src.engine.epo_engine.transform.transform1_epo_basic import (
    apply_epo_business_logic,
    clean_excel_artifacts_and_dates,
    execute_epo_declarative_schema_lock,
)
from src.engine.epo_engine.transform.transform2_project_lookup import (
    lookup_and_report_epo_budgets,
)

# Master Data Managers and Ingestion Steps
from src.engine.master_engine.project_master import run_project_master_load_update
from src.utils.config_loader import ConfigHub
from src.utils.dashboard_helper import print_production_metrics_dashboard
from src.utils.load_handler import execute_ultimate_storage_procedure
from src.utils.safe_io import atomic_write_parquet
from src.utils.upsert_handler import execute_cancellation_sync, execute_matrix_upsert
from src.utils.validators import get_engine_source_files, process_and_validate_file_pool

log = logging.getLogger(__name__)

APPROVAL_INFO_COLUMNS = ["epo_unique_id", "pr_approver", "requestor"]


def save_epo_approval_info(final_epo_db: pd.DataFrame, target_file: Path) -> None:
    """Silver side table: pr_approver / requestor per PO line. Gold never carries these columns."""
    info = final_epo_db[APPROVAL_INFO_COLUMNS].drop_duplicates(subset="epo_unique_id", keep="last")
    atomic_write_parquet(info.reset_index(drop=True), target_file)
    log.info(f"✨ [SUCCESS] EPO approval info saved: {target_file} ({len(info)} PO lines)")


def run_epo_pipeline_final_stages(
    raw_ingest_df: pd.DataFrame, 
    project_master_df: pd.DataFrame,
    has_new_cancels: bool,
    cancellation_history_df: pd.DataFrame,
    live_production_file: Path,
    vault_file: Path,
    validated_file_pool: list,
    archive_dir: Path,
    approval_info_file: Path
) -> pd.DataFrame:
    
    log.info("\n⚙️ [EPO ENGINE] Beginning purchase order execution workspace...")
    
    # --- STAGE 1: Drop repeating excel sub-headers and clean Julian dates ---
    delta_step1 = clean_excel_artifacts_and_dates(raw_ingest_df)

    # --- STAGE 2: Core EPO Business Logic Mappings (Amount Routing, INT/EXT, TX Types) ---
    # Safe from duplicates Cartesian memory explosions via first-entry mapping
    delta_step2 = apply_epo_business_logic(delta_step1)

    # --- STAGE 3: Decentralized Project/Budget Description Enrichment & GAP Reporting ---
    delta_step3 = lookup_and_report_epo_budgets(delta_step2, project_master_df)

    # --- STAGE 4: Absolute Structural Type Lock ---
    clean_inbound_delta = execute_epo_declarative_schema_lock(delta_step3)

    # --- STAGE 5: HIGH-VELOCITY MATRIX UPSERT UPDATE SYSTEM ---
    # Appends new lines and updates existing transaction modifications in Silver.
    # Dedup (exact rows, then PO + line keep='last') happens inside execute_matrix_upsert.
    consolidated_epo_db = execute_matrix_upsert(
        incoming_delta_df=clean_inbound_delta, 
        live_production_file=live_production_file, 
        engine_type="EPO"
    )

    # --- STAGE 6: RETROACTIVE ERP CANCELLATION ZERO-OUT SYNC ---
    # Scans the cancellation database and zeroes out target financial columns (no po_status writes).
    # Runs on EVERY EPO update, not only when new cancellation files arrive: a later EPO extract can
    # re-deliver an already-cancelled line with its amount, and the upsert would otherwise restore it.
    if not cancellation_history_df.empty:
        if has_new_cancels:
            log.info("\n  ↳ New cancellation files ingested.")
        final_clean_epo_db, cancellation_audit_df = execute_cancellation_sync(
            historical_epo_df=consolidated_epo_db,
            cancellation_history_df=cancellation_history_df
        )
    else:
        log.info("\n  ↳ [BYPASS] Cancellation history is empty. Skipping retroactive zero-out sync.")
        final_clean_epo_db = consolidated_epo_db
        cancellation_audit_df = pd.DataFrame()  # Empty audit dataframe for the dashboard

    # --- STAGE 7: PRESENTATION METRICS INSIGHTS GATE ---
    # MUST RUN FIRST: Calculates file sizes while they are still in the drop-zone!
    print_production_metrics_dashboard(
        validated_file_pool=validated_file_pool,
        raw_ingest_df=raw_ingest_df,
        clean_inbound_delta=clean_inbound_delta,
        final_db=final_clean_epo_db,
        engine_type="EPO",
        extra_audit_df=cancellation_audit_df
    )

    # --- STAGE 8: DUAL PERSISTENCE LOADING PROTOCOL ---
    # Compiles active database directly to Parquet backup archives, network vaults, 
    # and physically MOVES the raw files to the archive.
    execute_ultimate_storage_procedure(
        final_df=final_clean_epo_db,
        engine_type="EPO",
        live_production_file=live_production_file,
        vault_file=vault_file,
        validated_file_pool=validated_file_pool,
        archive_dir=archive_dir
    )

    # --- STAGE 9: APPROVAL INFO SIDE TABLE (Silver only, for analyst JOINs) ---
    save_epo_approval_info(final_clean_epo_db, approval_info_file)

    return final_clean_epo_db

def execute_daily_spend_pipeline():
    log.info("==================================================================")
    log.info("🚀 [EPO RUNNER] INITIALIZING STANDALONE SYSTEM EXTRACTION AUTOMATION")
    log.info("==================================================================")
    
    config = ConfigHub.get_main_config()
    schemas = ConfigHub.get_schema_config()
    
    # Resolve Environment Base Anchors from your configurations
    server_root = Path(config['environments']['internal_server_procure'])
    silver_root = Path(config['update_storage_layers']['silver']['project_root_path'])
    vault_root = Path(config['cold_storage_layers']['silver']['project_root_path'])
    
    # ------------------------------------------------------------------
    # CENTRALIZED RUNNER PATH METHOD (Anchored single source of truth)
    # ------------------------------------------------------------------
    # A. Target File System Coordinates (Local Workstation Silver)
    epo_meta = config['update_storage_layers']['silver']['engine_operation']['live_epo_spend_model']
    live_production_file = silver_root / epo_meta['folder'] / epo_meta['file_name']
    approval_meta = config['update_storage_layers']['silver']['engine_operation']['live_epo_approval_info']
    approval_info_file = silver_root / approval_meta['folder'] / approval_meta['file_name']

    # B. Isolated Cold Storage Vault Path (Server Vault Drive)
    vault_folder_str = config['cold_storage_layers']['silver']['database']['epo_spend_model_vault']
    vault_file = vault_root / vault_folder_str / epo_meta['file_name']

    # C. Inbound Source Drop-Zone (Anchored securely to the server root)
    inbound_folder_str = config['update_storage_layers']['bronze']['epo_path']
    file_pattern = schemas['epo_dataset_schema']['file_pattern']
    inbound_dir = server_root / inbound_folder_str
    
    raw_file_pool = get_engine_source_files(inbound_dir, file_pattern, allow_empty=True)
    validated_file_pool = process_and_validate_file_pool(raw_file_pool)

    # D. Archive Target Destination (Anchored securely to the server root)
    archive_base_str = config['archive_storage_layers']['bronze']['epo_archive_path']
    archive_dir = server_root / archive_base_str

    # ------------------------------------------------------------------
    # RUN STREAM PROCESSORS
    # ------------------------------------------------------------------
    # Load and sync baseline masters
    project_master_df = run_project_master_load_update()
    
    # Load overlapping ERP cancellation delta files
    # Catch the new boolean flag from the ingestor
    cancellation_history_df, has_new_cancels = run_po_cancellation_delta_ingest()
    
    epo_mapping = schemas['epo_dataset_schema']['column_name_mapping']
    raw_ingest_df = run_epo_extraction(validated_file_pool, epo_mapping)
    
    run_epo_pipeline_final_stages(
        raw_ingest_df=raw_ingest_df,
        project_master_df=project_master_df,
        cancellation_history_df=cancellation_history_df,
        has_new_cancels=has_new_cancels,
        live_production_file=live_production_file,
        vault_file=vault_file,
        validated_file_pool=validated_file_pool,
        archive_dir=archive_dir,
        approval_info_file=approval_info_file
    )

    log.info("\n🏁 [EPO RUNNER] Standalone purchase order engine execution completed successfully.")
    log.info("==================================================================\n")

if __name__ == "__main__":
    from src.utils.logger import log_run

    with log_run("epo_engine"):
        execute_daily_spend_pipeline()