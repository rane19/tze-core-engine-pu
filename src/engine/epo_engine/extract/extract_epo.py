# src/engine/epo_engine/extract/extract_epo.py
import logging

import pandas as pd

log = logging.getLogger(__name__)


def run_epo_extraction(validated_file_pool: list, epo_mapping: dict) -> pd.DataFrame:
    """
    Extraction Layer: Processes .xlsx files and executes a full directory schema audit.
    """
    log.info("[EPO ENGINE] Ingesting common file pool list into extraction layer...")
    
    if not validated_file_pool:
        log.warning("  ↳ [WARNING] Validated file pool is empty. Returning blank workspace dataframe.")
        return pd.DataFrame()

    expected_raw_headers = list(epo_mapping.keys())
    required_english_columns = list(epo_mapping.values())

    # ------------------------------------------------------------------
    # CUMULATIVE SCHEMA COMPLIANCE GATE (Full Directory Audit)
    # ------------------------------------------------------------------
    log.info("  ↳ [GUARD] Auditing physical column presence across all raw Excel segments...")
    discovered_schema_faults = {}

    for f_path, _ in validated_file_pool:
        # Fast-read only the header row of the Excel file
        raw_sample_df = pd.read_excel(f_path, engine="openpyxl", nrows=0)
        actual_raw_headers = list(raw_sample_df.columns)
        
        missing_columns = [col for col in expected_raw_headers if col not in actual_raw_headers]
        
        if missing_columns:
            discovered_schema_faults[f_path.name] = missing_columns

    if discovered_schema_faults:
        report_lines = ["\n❌ CRITICAL EXTRACTION FAILURE: Multiple EPO files contain invalid schemas!"]
        for file_name, bad_cols in discovered_schema_faults.items():
            report_lines.append(f"  • File: '{file_name}' ➡️ Missing Columns: {bad_cols}")
        raise KeyError("\n".join(report_lines))

    # ------------------------------------------------------------------
    # SAFE CONSOLIDATION MERGE
    # ------------------------------------------------------------------
    log.info("  ↳ [PASS] All source files cleared structural checks. Proceeding to merge...")    
    # We enforce string types globally upon ingestion to prevent mixed-type Arrow crashes later
    concat_epo_df = pd.concat(
        (
            pd.read_excel(f_path, engine="openpyxl", dtype=str)
            .rename(columns=epo_mapping)[required_english_columns]
            for f_path, _ in validated_file_pool
        ),
        ignore_index=True
    )
    
    log.info(f"[SUCCESS] Consolidated EPO Operational Layer generated: {len(concat_epo_df):,} total rows.")
    return concat_epo_df