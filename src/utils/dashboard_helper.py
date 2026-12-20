# src/utils/dashboard_helper.py
from pathlib import Path

import pandas as pd


def print_production_metrics_dashboard(
    validated_file_pool: list,
    raw_ingest_df: pd.DataFrame,
    clean_inbound_delta: pd.DataFrame,
    final_db: pd.DataFrame,
    engine_type: str,
    extra_audit_df: pd.DataFrame = None
):
    """
    Unified Reporting Suite: Compiles and prints a highly scannable execution report
    for both GL and EPO engines. Handles row metrics, file footprints, and financial sums.
    """
    engine_key = engine_type.upper()
    print("\n" + "=" * 66)
    print(f"📊 [EXECUTION METRICS DASHBOARD] {engine_key} PIPELINE RUN SUMMARY")
    print("=" * 66)
    
    # --- PART 0: Inbound File Footprint Analysis ---
    num_files = len(validated_file_pool)
    total_bytes = sum(Path(f_path).stat().st_size for f_path, _ in validated_file_pool)
    total_mb = total_bytes / (1024 * 1024)
    
    print("📁 Inbound Source Data Footprint:")
    print(f"  • Raw {engine_key} Files Processed : {num_files:,} files")
    print(f"  • Total Inbound File Size : {total_mb:.2f} MB")
    print("-" * 66)
    
    # --- PART 1: Row Metrics Gate ---
    raw_rows = len(raw_ingest_df)
    proceed_rows = len(clean_inbound_delta)
    proceed_cols = len(clean_inbound_delta.columns) if proceed_rows > 0 else 0
    
    print("⚡ Inbound Data Volume Metrics:")
    print(f"  • Initially Extracted Rows  : {raw_rows:,} rows")
    print(f"  • Post-Processed Delta Rows : {proceed_rows:,} rows (Columns: {proceed_cols})")
    
    # Dynamically print special row metrics depending on the engine
    if engine_key == "GL" and extra_audit_df is not None:
        print(f"  • Removed Compliance Rows : {len(extra_audit_df):,} rows")
    elif engine_key == "EPO" and extra_audit_df is not None:
        print(f"  • Retroactively Zeroed Rows : {len(extra_audit_df):,} rows")
        
    print("-" * 66)
    
    # --- PART 2: Financial Aggregation Matrix ---
    print("💰 Financial Weight Summary (Based on Final Output Database):")
    
    if len(final_db) > 0 and 'transaction_type' in final_db.columns:
        # Resolve column names depending on engine type[cite: 5]
        id_col = 'ap_number' if engine_key == "GL" else 'po_number'
        amt_col = 'ap_amount' if engine_key == "GL" else 'final_po_amount'
        
        financial_summary = final_db.groupby('transaction_type').agg(
            unique_id_count=(id_col, 'nunique'),
            total_amount=(amt_col, 'sum')
        )
        
        id_header = 'UNIQUE ID COUNT' if engine_key == "GL" else 'UNIQUE PO COUNT'
        amt_header = 'TOTAL AP AMOUNT' if engine_key == "GL" else 'TOTAL PO AMOUNT'
        
        print(f"  {'TX TYPE':<12} | {id_header:<18} | {amt_header:<20}")
        print(f"  {'-'*12}-+-{'-'*18}-+-{'-'*20}")
        
        for tx_type, row in financial_summary.iterrows():
            unique_count = int(row['unique_id_count'])
            total_sum = float(row['total_amount'])
            print(f"  {tx_type!s:<12} | {unique_count:>18,} | {total_sum:>20,.2f}")
    else:
        print("  ↳ [NOTICE] No active rows available to aggregate financial metrics.")
        
    print("=" * 66 + "\n")