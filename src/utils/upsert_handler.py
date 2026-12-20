# src/utils/upsert_handler.py
import hashlib
import logging
from pathlib import Path

import numpy as np
import pandas as pd

log = logging.getLogger(__name__)


def generate_incoming_unique_ids(incoming_df: pd.DataFrame, engine_type: str) -> pd.DataFrame:
    """
    Constructs the permanent unique tracking keys for incoming delta batches.
    - GL: Composite Hash Key (with deterministic duplicate tie-breaker)
    - EPO: "po_number" + "line_number"
    - CANCELLATION: "po_number_header" + "line_number"
    """
    working_df = incoming_df.copy()
    engine_key = engine_type.upper()

    # ====================================================================
    # 🛡️ FATAL ERROR GUARD: Prevent Same-Batch File Duplication
    # ====================================================================
    initial_count = len(working_df)
    working_df = working_df.drop_duplicates(ignore_index=True)
    duplicate_count = initial_count - len(working_df)
    
    if duplicate_count > 0:
        log.warning(f"  ↳ ⚠️ [WARNING] Removed {duplicate_count} exact duplicate rows from batch (Likely duplicated raw file submission).")
    # ====================================================================   
    if engine_key == "GL":
        # 1. Create a deterministic tie-breaker for identical journal splits
        working_df['tie_breaker'] = working_df.groupby(
            ['ap_number', 'org_code', 'gl_posting_date', 'description', 'ap_amount'],
            dropna=False
        ).cumcount().astype(str)

        # 2. Add the tie-breaker to the hash payload
        def calculate_row_hash(row):
            payload = f"{row.get('description', '')}_{row.get('ap_amount', 0)}_{row.get('tie_breaker', '0')}"
            return hashlib.md5(payload.encode('utf-8')).hexdigest()[:12]
        
        text_hash = working_df.apply(calculate_row_hash, axis=1)
        
        # 3. Generate the final guaranteed-unique index
        working_df['gl_unique_id'] = (
            working_df['ap_number'].astype(str) + "_" +
            working_df['org_code'].astype(str) + "_" +
            working_df['gl_posting_date'].astype(str) + "_" +
            text_hash
        )
        working_df.set_index('gl_unique_id', inplace=True)
        working_df.drop(columns=['tie_breaker'], inplace=True) # Cleanup

    elif engine_key == "EPO":
        working_df['epo_unique_id'] = (
            working_df['po_number'].astype(str).str.strip() + "_" +
            working_df['line_number'].astype(str).str.strip()
        )
        working_df.set_index('epo_unique_id', inplace=True)

    elif engine_key == "CANCELLATION":
        working_df['epo_unique_id'] = (
            working_df['po_number_header'].astype(str).str.strip() + "_" +
            working_df['line_number'].astype(str).str.strip()
        )
        working_df.set_index('epo_unique_id', inplace=True)
        
    return working_df

def execute_matrix_upsert(
    incoming_delta_df: pd.DataFrame, 
    live_production_file: Path, 
    engine_type: str
) -> pd.DataFrame:
    """
    Standard Engine Upsert: Executes high-velocity line-by-line metadata swaps
    and handles brand-new row additions cleanly.
    """

    # ------------------------------------------------------------------
    # 🛠️ THE FIX: Centralized Delta Sanitization
    # ------------------------------------------------------------------
    # 1. Drop perfect identical row duplicates (Excel double-entries)
    safe_delta_df = incoming_delta_df.drop_duplicates().reset_index(drop=True)
    
    # 2. Dynamic Primary Key Deduplication based on the Engine Type
    if engine_type == "EPO":
        # EPO's unique identifier is the PO Number + Line Number
        pk_cols = ['po_number', 'line_number']
    elif engine_type == "GL":
        # GL lines often share the same AP number! We should NOT drop by AP number alone.
        # GL uniqueness is handled securely by the hash generator below.
        pk_cols = [] 
    else:
        pk_cols = []

    # If the required primary keys exist in the dataframe, enforce strict uniqueness
    if pk_cols and all(col in safe_delta_df.columns for col in pk_cols):
        safe_delta_df = safe_delta_df.drop_duplicates(subset=pk_cols, keep='last').reset_index(drop=True)
        
    engine_key = engine_type.upper()
    log.info(f"🔄 [UPSERT ENGINE] Comparing incoming [{engine_key}] delta rows...")
    
    # ✅ FIX: Pass the cleaned safe_delta_df into the generator!
    new_data = generate_incoming_unique_ids(safe_delta_df, engine_key)
    
    id_col = 'gl_unique_id' if engine_key == "GL" else 'epo_unique_id'
    
    if not live_production_file.exists():
        log.info("  ↳ No active production database file found. Initializing primary baseline.")
        return new_data.reset_index()

    historical_db = pd.read_parquet(live_production_file)
    
    if id_col in historical_db.columns:
        historical_db.set_index(id_col, inplace=True)
    elif historical_db.index.name == id_col:
        pass 
    else:
        raise KeyError(f"❌ CRITICAL STRUCTURE FAILURE: '{id_col}' is missing from database schema.")

    historical_db.update(new_data)
    
    new_keys_mask = ~new_data.index.isin(historical_db.index)
    brand_new_rows = new_data[new_keys_mask]
    
    final_merged_db = pd.concat([historical_db, brand_new_rows], axis=0)
    final_merged_db.reset_index(inplace=True)
    
    return final_merged_db

def execute_cancellation_sync(
    historical_epo_df: pd.DataFrame, 
    cancellation_history_df: pd.DataFrame
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    Applies retroactive zero-outs on target transaction fields based on cancellation data.
    Does NOT modify status fields in the core EPO dataframe.
    """
    log.info("🔒 [CANCELLATION SYNC] Checking historical database for retroactive cancellations...")
    
    # --- 🛡️ NEW GUARD CLAUSES (Efficiency Check) ---
    if cancellation_history_df.empty:
        log.info("  ↳ [SKIP] Cancellation database is completely empty. Bypassing sync.")
        return historical_epo_df, pd.DataFrame()
        
    if historical_epo_df.empty:
        log.info("  ↳ [SKIP] EPO historical database is empty. Bypassing sync.")
        return historical_epo_df, pd.DataFrame()
    # -----------------------------------------------

    # 1. Map tracking keys cleanly and index both dataframes
    epo_indexed = generate_incoming_unique_ids(historical_epo_df, "EPO")
    cancel_indexed = generate_incoming_unique_ids(cancellation_history_df, "CANCELLATION")

    # 2. Skip GASNET rows to save processing memory
    searchable_mask = epo_indexed['transaction_type'] != 'GASNET'
    searchable_universe_ids = epo_indexed.loc[searchable_mask].index.values
    cancel_ids = cancel_indexed.index.values

    # 3. Perform vectorized match
    matched_ids_mask = np.isin(searchable_universe_ids, cancel_ids)
    matched_ids_to_cancel = searchable_universe_ids[matched_ids_mask]
    matched_count = matched_ids_mask.sum()

    if matched_count > 0:
        log.info(f"  ↳ MATCH FOUND: Zeroing out {matched_count:,} matched cancellation lines...")
        
        # Isolate targets for auditing
        cancellation_audit_df = epo_indexed.loc[matched_ids_to_cancel].copy().reset_index()

        # In-place vectorized zero-outs of numeric columns
        zero_out_columns = ['po_amount_raw', 'final_po_amount', 'invoice_amount']
        epo_indexed.loc[matched_ids_to_cancel, zero_out_columns] = 0.0
        
        log.info("  ↳ Spend totals zeroed out successfully.")
    else:
        log.info("  ↳ Scan complete. No active matching records found for this cancellation batch.")
        # Define the variable here so it exists for the return statement
        cancellation_audit_df = pd.DataFrame()
        
    # Flatten the index back into clean columns
    modified_epo_df = epo_indexed.reset_index()
    
    return modified_epo_df, cancellation_audit_df
