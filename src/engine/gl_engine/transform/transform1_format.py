# src/engine/gl_engine/transform/transform1_format.py
import logging
import unicodedata

import pandas as pd

from src.utils.config_loader import ConfigHub

log = logging.getLogger(__name__)


def clean_zenkaku_string(text):
    if pd.isnull(text):
        return ""
    return unicodedata.normalize('NFKC', str(text)).strip()

def clean_gl_chain_transformation(df: pd.DataFrame) -> pd.DataFrame:
    log.info("\n[TRANSFORM ENGINE] Executing declarative YAML schema type lock...")
    df_transformed = df.copy()
    
    # 1. Base Canonical Zenkaku Cleaning
    if 'description' in df_transformed.columns:
        df_transformed['description'] = df_transformed['description'].apply(clean_zenkaku_string)
        
    # 2. Dynamic Text Scrubbing
    schemas = ConfigHub.get_schema_config()
    scrub_rules = schemas['gl_dataset_schema'].get('text_scrubbing_rules', [])
    
    for rule in scrub_rules:
        target_col = rule['target_column']
        find_pattern = rule['find']
        replace_with = rule['replace_srab']
        
        if target_col in df_transformed.columns:
            df_transformed[target_col] = (
                df_transformed[target_col]
                .astype(str)
                .str.replace(find_pattern, replace_with, regex=True)
            )

    # ====================================================================
    # DECLARATIVE SCHEMA LOCK (Zero Hardcoded If/Else Searches)
    # ====================================================================
    # Extract the struct layout map from your YAML profile
    type_declarations = schemas['gl_dataset_schema'].get('strict_type_declarations', {})

    for col in df_transformed.columns:
        declared_type = type_declarations.get(col, "string")
        
        if "datetime64" in str(declared_type):
            # pd.to_datetime automatically figures out formats like "3/1/2024" without crashing
            df_transformed[col] = pd.to_datetime(df_transformed[col], errors='coerce')
        else:
            # Standard types (string, float64, int64) still convert normally
            df_transformed[col] = df_transformed[col].astype(declared_type)

    log.info("✅ [PASS] All datasets cast to declarative types successfully.")
    return df_transformed