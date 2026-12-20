# src/inference_bridge/date_range_classifier.py
import argparse
import logging
import sys
import warnings
from datetime import datetime
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd
from sklearn.exceptions import InconsistentVersionWarning

# Suppress minor version discrepancy warnings during joblib unpickling
warnings.filterwarnings("ignore", category=InconsistentVersionWarning)

# 1. Resolve Project A (Spend Core Engine) Root
PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.append(str(PROJECT_ROOT))

# Project A Configuration Loader
# 2. Clean Enterprise Import from Installed Project B Package
from cascading_classifier.model_management.model_registry import ModelRegistry

from src.utils.config_loader import ConfigHub

log = logging.getLogger(__name__)

# Load Project A main configuration
main_cfg = ConfigHub.get_main_config()


def extract_and_classify_by_date_range(
    start_yyyymm: str,
    end_yyyymm: str,
    row_limit: int = 3000,
    only_unclassified: bool = True
) -> pd.DataFrame:
    """
    Extracts a specified YYYYMM date range from Gold DuckDB with pagination/limit cap,
    formats features, runs prediction using active Vault Model, and exports to the 
    classification_operation directory configured in main_config.yaml.
    """
    log.info("==================================================================")
    log.info(f"🎯 [INFERENCE BRIDGE] EXTRACTING RANGE: {start_yyyymm} ➔ {end_yyyymm}")
    log.info(f"📏 [ROW LIMIT CAP] Maximum Rows Allowed per Batch: {row_limit}")
    log.info(f"🔍 [UNCLASSIFIED FILTER] Only Fetch Pending Rows: {only_unclassified}")
    log.info("==================================================================")

    # Locate Silver/Gold Layer Paths from YAML Configuration
    silver_root = Path(main_cfg['update_storage_layers']['silver']['project_root_path'])
    gold_root = Path(main_cfg['update_storage_layers']['gold']['project_root_path'])
    gold_db_meta = main_cfg['update_storage_layers']['gold']['engine_operation']['live_query_spend_core']
    gold_duckdb_path = gold_root / gold_db_meta['folder'] / gold_db_meta['file_name']

    if not gold_duckdb_path.exists():
        raise FileNotFoundError(f"🛑 Gold DuckDB Data Warehouse not found at: '{gold_duckdb_path}'")

    # 1. QUERY GOLD DUCKDB BY YYYYMM RANGE WITH PAGINATION & STATE FILTER
    log.info("\n[Step 1/4] Querying Gold DuckDB Data Warehouse...")
    conn = duckdb.connect(str(gold_duckdb_path), read_only=True)
    
    try:
        # Check if classified_by column exists in spend_core_db schema
        db_cols = [c[0] for c in conn.execute("DESCRIBE spend_core_db").fetchall()]
        has_status_col = 'classified_by' in db_cols

        base_query = """
            SELECT * 
            FROM spend_core_db 
            WHERE strftime(CAST("PO/AP Date" AS DATE), '%Y%m') >= ?
              AND strftime(CAST("PO/AP Date" AS DATE), '%Y%m') <= ?
        """
        
        # State Filter: Exclude already auto-classified rows if requested and column exists
        if only_unclassified and has_status_col:
            base_query += " AND (classified_by IS NULL OR classified_by = '' OR classified_by = 'REQUIRES_HUMAN_AUDIT')"

        base_query += " ORDER BY \"PO/AP Date\" DESC LIMIT ?"
        
        df_range = conn.execute(base_query, [str(start_yyyymm), str(end_yyyymm), int(row_limit)]).df()
    finally:
        conn.close()

    log.info(f"📥 Retried {len(df_range)} pending record(s) for range [{start_yyyymm} - {end_yyyymm}].")

    if df_range.empty:
        log.info("✨ No remaining unclassified records found for the requested date range!")
        return pd.DataFrame()

    # 2. LOAD ACTIVE MODEL FROM VAULT MANIFEST (HANDSHAKE)
    log.info("\n[Step 2/4] Handshake: Loading Active Production Model from Vault Manifest...")
    active_model = ModelRegistry.load_active_model()
    
    if active_model is None:
        raise RuntimeError("🛑 Inference failed: No active model manifest found in shared vault!")

    # 3. PREPARE FEATURE MATRIX ('combined_text')
    log.info("\n[Step 3/4] Constructing 'combined_text' Feature Matrix...")
    supplier = df_range['Supplier_Search'].fillna('UNKNOWN_SUPPLIER').astype(str) if 'Supplier_Search' in df_range.columns else pd.Series('UNKNOWN_SUPPLIER', index=df_range.index)
    account = df_range['Account Code Desc'].fillna('UNKNOWN_ACCOUNT').astype(str) if 'Account Code Desc' in df_range.columns else pd.Series('UNKNOWN_ACCOUNT', index=df_range.index)
    desc = df_range['Description'].fillna('').astype(str) if 'Description' in df_range.columns else pd.Series('', index=df_range.index)

    df_range['combined_text'] = supplier + " " + account + " " + desc
    
    if 'PO Amount' not in df_range.columns:
        df_range['PO Amount'] = 0.0

    X_inference = df_range[['combined_text', 'PO Amount']].copy()

    # 4. EXECUTE ML PREDICTION & CONFIDENCE MASK
    log.info("\n[Step 4/4] Executing Batch Inference & Probability Matrix...")
    prob_matrix = active_model.predict_proba(X_inference)
    max_probs = np.max(prob_matrix, axis=1)
    max_indices = np.argmax(prob_matrix, axis=1)
    predicted_classes = active_model.classes_[max_indices]

    df_range['confidence_score'] = np.round(max_probs, 4)
    df_range['predicted_category'] = predicted_classes

    schema_cfg = ConfigHub.get_schema_config()
    confidence_cutoff = float(schema_cfg.get('evaluation_thresholds', {}).get('confidence_cutoff', 0.60))
    df_range['classified_by'] = np.where(max_probs >= confidence_cutoff, 'LAYER_2_ML', 'REQUIRES_HUMAN_AUDIT')

    # 5. EXPORT TO UPDATED YAML CONFIG LOCATION (classification_operation)
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    class_meta = main_cfg['update_storage_layers']['silver']['classification_operation']
    out_folder = silver_root / class_meta['folder']
    out_folder.mkdir(parents=True, exist_ok=True)
    
    base_stem = Path(class_meta['file_name']).stem
    out_file = out_folder / f"{base_stem}_{start_yyyymm}_to_{end_yyyymm}_{timestamp}.xlsx"
    
    df_range.to_excel(out_file, index=False)
    
    log.info(f"\n✅ [SUCCESS] Exported {len(df_range)} classified rows to Excel: '{out_file}'")
    return df_range


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Spend Core ML Date-Range Classifier Bridge")
    parser.add_argument("--start", type=str, required=True, help="Start Date in YYYYMM format (e.g. 202601)")
    parser.add_argument("--end", type=str, required=True, help="End Date in YYYYMM format (e.g. 202603)")
    parser.add_argument("--limit", type=int, default=3000, help="Maximum row limit cap per run (default: 3000)")
    parser.add_argument("--all", action="store_true", help="Set flag to process ALL rows (including previously classified)")

    args = parser.parse_args()
    from src.utils.logger import log_run

    with log_run("date_range_classifier"):
        extract_and_classify_by_date_range(
            start_yyyymm=args.start,
            end_yyyymm=args.end,
            row_limit=args.limit,
            only_unclassified=not args.all
        )