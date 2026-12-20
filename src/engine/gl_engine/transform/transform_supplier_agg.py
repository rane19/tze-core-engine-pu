# src/engine/gl_engine/transform/transform_supplier_agg.py
import logging

import pandas as pd

from src.utils.config_loader import ConfigHub

log = logging.getLogger(__name__)


def standardize_supplier_search_names(gl_df: pd.DataFrame) -> pd.DataFrame:
    """
    Generates the unified 'supplier_search' column for Gold Layer aggregation.
    Reads dynamic standardization overrides from schema_config.yaml to fix 
    downgraded FB payment info and resolve vendor aliases.
    """
    log.info("  ↳ [GL TRANSFORM] Generating standardized 'supplier_search' dimensions...")

    df = gl_df.copy()
    schemas = ConfigHub.get_schema_config()
    
    # 1. Initialize the baseline with the raw supplier name
    df['supplier_search'] = df['supplier']
    
    # 2. Extract the standardization rules from the YAML schema
    enrichment_rules = schemas.get('gl_supplier_info_enrichment_rules', {})
    search_rules = enrichment_rules.get('supplier_search_standardization', {})
    
    # ------------------------------------------------------------------
    # Rule A: Dynamic Copy Rules (e.g., FB- prefix replacements)
    # ------------------------------------------------------------------
    for rule in search_rules.get('dynamic_copy_rules', []):
        match_col = rule['match_column']
        prefix = rule['starts_with']
        target_col = rule['copy_from_column']
        
        # Ensure the columns exist to prevent crashes
        if match_col in df.columns and target_col in df.columns:
            mask = df[match_col].astype(str).str.startswith(prefix, na=False)
            if mask.any():
                df.loc[mask, 'supplier_search'] = df.loc[mask, target_col]
                
    # ------------------------------------------------------------------
    # Rule B: Static Override Rules (e.g., Kokubu Business Support)
    # ------------------------------------------------------------------
    for rule in search_rules.get('static_override_rules', []):
        match_col = rule['match_column']
        keyword = rule['contains_keyword']
        fixed_value = rule['set_value']
        
        if match_col in df.columns:
            mask = df[match_col].astype(str).str.contains(keyword, na=False)
            if mask.any():
                df.loc[mask, 'supplier_search'] = fixed_value
                
    return df