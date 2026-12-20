# src/engine/gl_engine/extract/extract_gl.py
import logging

import pandas as pd

log = logging.getLogger(__name__)


def run_gl_extraction(validated_file_pool: list, gl_mapping: dict) -> pd.DataFrame:
    """
    Extraction Layer: Accepts a pre-validated common file pool list and header mapping matrix.
    Scans the entire directory to catch and report ALL schema issues simultaneously.
    """
    log.info("[GL ENGINE] Ingesting common file pool list into extraction layer...")
    
    if not validated_file_pool:
        log.warning("  ↳ [WARNING] Validated file pool is empty. Returning blank workspace dataframe.")
        return pd.DataFrame()

    expected_raw_headers = list(gl_mapping.keys())
    required_english_columns = list(gl_mapping.values())

    # ------------------------------------------------------------------
    # CUMULATIVE SCHEMA COMPLIANCE GATE (Full Directory Audit)
    # ------------------------------------------------------------------
    log.info("  ↳ [GUARD] Auditing physical column presence across all raw segments...")
    
    # This dictionary will store all discovered errors: { "file_name": ["missing_col1", "missing_col2"] }
    discovered_schema_faults = {}

    for f_path, enc in validated_file_pool:
        # Fast-read header row (row 0)
        raw_sample_df = pd.read_csv(f_path, sep=",", engine="python", encoding=enc, nrows=0)
        actual_raw_headers = list(raw_sample_df.columns)
        
        # Identify missing Japanese source columns for this specific file
        missing_columns = [col for col in expected_raw_headers if col not in actual_raw_headers]
        
        if missing_columns:
            # Instead of crashing, record the error and keep moving!
            discovered_schema_faults[f_path.name] = missing_columns

    # CRITICAL AUDIT CHECKPOINT: If any errors were logged, format a complete report and halt
    if discovered_schema_faults:
        report_lines = ["\n❌ CRITICAL EXTRACTION FAILURE: Multiple source files contain invalid schemas!"]
        for file_name, bad_cols in discovered_schema_faults.items():
            report_lines.append(f"  • File: '{file_name}' ➡️ Missing Columns: {bad_cols}")
        report_lines.append("  • Action: Please have the operational team re-export the flagged reports.\n")
        
        # Throw the final compiled exception error text
        raise KeyError("\n".join(report_lines))

    # ------------------------------------------------------------------
    # SAFE CONSOLIDATION MERGE (Only runs if zero faults were discovered)
    # ------------------------------------------------------------------
    log.info("  ↳ [PASS] All source files cleared structural column checks. Proceeding to merge...")    
    concat_gl_df = pd.concat(
        (
            pd.read_csv(f_path, sep=",", engine="python", encoding=enc)
            .rename(columns=gl_mapping)[required_english_columns]
            for f_path, enc in validated_file_pool
        ),
        ignore_index=True
    )
    
    log.info(f"[SUCCESS] Consolidated GL Operational Layer generated: {len(concat_gl_df):,} total rows.")
    return concat_gl_df