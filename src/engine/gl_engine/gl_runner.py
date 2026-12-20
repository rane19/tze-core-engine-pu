# src/gl_runner.py
import logging
import sys
from pathlib import Path

import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[3]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.append(str(PROJECT_ROOT))

from src.engine.gl_engine.extract.extract_gl import run_gl_extraction
from src.engine.gl_engine.transform.transform1_format import (
    clean_gl_chain_transformation,
)
from src.engine.gl_engine.transform.transform2_supplier_info import (
    enrich_gl_supplier_dimensions,
)
from src.engine.gl_engine.transform.transform3_basic_proceed import (
    lookup_and_report_gl_projects,
    transform_gl_basic_proceed,
)
from src.engine.gl_engine.transform.transform4_financial_clean import (
    apply_gl_confidential_guards,
)
from src.engine.gl_engine.transform.transform_supplier_agg import (
    standardize_supplier_search_names,
)
from src.engine.master_engine.project_master import run_project_master_load_update

# Engine Processing Steps
from src.engine.master_engine.supplier_master import run_supplier_master_load_update
from src.utils.config_loader import ConfigHub
from src.utils.dashboard_helper import print_production_metrics_dashboard
from src.utils.load_handler import execute_ultimate_storage_procedure
from src.utils.upsert_handler import execute_matrix_upsert
from src.utils.validators import get_engine_source_files, process_and_validate_file_pool

log = logging.getLogger(__name__)


def run_gl_pipeline_final_stages(
    raw_ingest_df: pd.DataFrame, 
    supplier_df: pd.DataFrame, 
    project_master_df: pd.DataFrame,
    config: dict, 
    live_production_file: Path,
    vault_file: Path,
    validated_file_pool: list,
    archive_dir: Path
) -> pd.DataFrame:
    
    log.info("\n⚙️ [GL ENGINE] Beginning general ledger execution workspace...")
    
    # --- STAGE 1: Absolute Structural Type Lock & Normalization ---
    delta_step1 = clean_gl_chain_transformation(raw_ingest_df)

    # --- STAGE 2: Core Ledger Filtering ---
    delta_step2 = transform_gl_basic_proceed(delta_step1)

    # --- STAGE 3: Supplier Enrichment Joining & Safe Guards ---
    delta_step3 = enrich_gl_supplier_dimensions(delta_step2, supplier_df)
    # --- STAGE 3.3 : Supplier Search Aggregation ---
    delta_step3_3 = standardize_supplier_search_names(delta_step3)
    # --- STAGE 3.5: Decentralized Project/Budget Description Enrichment & GAP Reporting ---
    delta_step3_5 = lookup_and_report_gl_projects(delta_step3_3, project_master_df)

    # --- STAGE 4: Security Filters (Capture both clean and removed rows) ---
    clean_inbound_delta, remove_db = apply_gl_confidential_guards(delta_step3_5)

    # --- STAGE 5: HIGH-VELOCITY MATRIX UPSERT UPDATE SYSTEM ---
    final_consolidated_model_db = execute_matrix_upsert(
        incoming_delta_df=clean_inbound_delta, 
        live_production_file=live_production_file, 
        engine_type="GL"
    )

    # --- STAGE 6: PRESENTATION METRICS INSIGHTS GATE ---
    print_production_metrics_dashboard(
    validated_file_pool=validated_file_pool,
    raw_ingest_df=raw_ingest_df,
    clean_inbound_delta=clean_inbound_delta,
    final_db=final_consolidated_model_db,
    engine_type="GL",
    extra_audit_df=remove_db  # Pass the removed compliance records
    )

    # --- STAGE 7: DUAL PERSISTENCE LOADING PROTOCOL ---
    execute_ultimate_storage_procedure(
        final_df=final_consolidated_model_db,
        engine_type="GL",
        live_production_file=live_production_file,
        vault_file=vault_file,
        validated_file_pool=validated_file_pool,
        archive_dir=archive_dir
    )

    return final_consolidated_model_db

def execute_daily_spend_pipeline():
    log.info("==================================================================")
    log.info("🚀 [GL RUNNER] INITIALIZING STANDALONE SYSTEM EXTRACTION AUTOMATION")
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
    gl_meta = config['update_storage_layers']['silver']['engine_operation']['live_gl_spend_model']
    live_production_file = silver_root / gl_meta['folder'] / gl_meta['file_name']

    # B. Isolated Cold Storage Vault Path (Server Vault Drive)
    vault_folder_str = config['cold_storage_layers']['silver']['database']['gl_spend_model_core_vault']
    vault_file = vault_root / vault_folder_str / gl_meta['file_name']

    # C. Inbound Source Drop-Zone (Anchored securely to the server root)
    inbound_folder_str = config['update_storage_layers']['bronze']['gl_path']
    file_pattern = schemas['gl_dataset_schema']['file_pattern']
    inbound_dir = server_root / inbound_folder_str
    
    raw_file_pool = get_engine_source_files(inbound_dir, file_pattern, allow_empty=True)
    validated_file_pool = process_and_validate_file_pool(raw_file_pool)

    # D. Archive Target Destination (Anchored securely to the server root)
    archive_base_str = config['archive_storage_layers']['bronze']['gl_archive_path']
    archive_dir = server_root / archive_base_str

    # ------------------------------------------------------------------
    # RUN STREAM PROCESSORS
    # ------------------------------------------------------------------
    # Load Supplier Master updates natively
    supplier_df = run_supplier_master_load_update()

    # Load Project Code Master updates natively
    project_master_df = run_project_master_load_update()
    
    gl_mapping = schemas['gl_dataset_schema']['gl_column_name_mapping']
    raw_ingest_df = run_gl_extraction(validated_file_pool, gl_mapping)
    
    run_gl_pipeline_final_stages(
        raw_ingest_df=raw_ingest_df, 
        supplier_df=supplier_df, 
        project_master_df=project_master_df,
        config=config, 
        live_production_file=live_production_file,
        vault_file=vault_file,
        validated_file_pool=validated_file_pool,
        archive_dir=archive_dir
    )
    
    log.info("\n🏁 [GL RUNNER] Standalone general ledger engine execution completed successfully.")
    log.info("==================================================================\n")

if __name__ == "__main__":
    from src.utils.logger import log_run

    with log_run("gl_engine"):
        execute_daily_spend_pipeline()