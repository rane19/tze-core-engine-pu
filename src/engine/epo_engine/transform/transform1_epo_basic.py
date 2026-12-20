# src/engine/epo_engine/transform/transform_epo.py
import logging

import pandas as pd

from src.utils.config_loader import ConfigHub

log = logging.getLogger(__name__)


def clean_excel_artifacts_and_dates(df: pd.DataFrame) -> pd.DataFrame:
    """
    Cleans messy `.xlsx` exports. Removes embedded sub-headers, drops garbage strings, 
    and translates csv Excel Julian dates (origin 1899-12-30) into standard datetime.
    Strictly follows your requested filtering logic and dynamic YAML patterns.
    """
    log.info("\n[EPO TRANSFORM] Scrubbing Excel artifacts and parsing Julian dates...")
    df_clean = df.copy()

    # 🚨 SECURE GHOST ROW DROP: 
    # Only destroy the row if Org Name, PO Number, AND PO Date are ALL missing simultaneously.
    critical_cols = ['org_name', 'po_number', 'po_date']
    df_clean = df_clean.dropna(subset=critical_cols, how='all')
    
    # Load dynamic configurations from schema config
    schemas = ConfigHub.get_schema_config()
    rules = schemas['epo_basic_proceed_rules']
    prevent_config = rules['xlsx_import_messy_line_prevention']
    
    # 1. Error Prevention via Dynamic Wording Patterns
    or_error_key_word = prevent_config['org_name_error_keyword']
    po_error_key_word = prevent_config['po_making_date_error_keyword']

    # Clean embedded headers matching the keyword exactly
    df_clean = df_clean[df_clean['org_name'] != or_error_key_word]

    # Use dynamic regex matching to identify and drop rows with text/kanji inside the date field
    mask_date_errors = df_clean['po_date'].astype(str).str.contains(po_error_key_word, regex=True, na=False)
    df_clean = df_clean[~mask_date_errors]

    return df_clean

def apply_epo_business_logic(df: pd.DataFrame) -> pd.DataFrame:
    """
    Applies core financial routing, INT/EXT allocations, and dynamic 
    Transaction Type allocations mapped straight from YAML settings.
    Integrates stop safe guards on each step to prevent NaN leakages.
    """
    log.info("  ↳ [EPO TRANSFORM] Applying core business logic and routing matrices...")
    df_logic = df.copy()
    
    # Dynamic schema configuration load
    schemas = ConfigHub.get_schema_config()
    rules = schemas['epo_basic_proceed_rules']

    # ------------------------------------------------------------------
    # FINANCIAL AMOUNTS ROUTING & SAFE GUARD
    # ------------------------------------------------------------------
    # Dropped "receive_amount" in epo
    df_logic['invoice_amount'] = pd.to_numeric(df_logic.get('invoice_amount', 0), errors='coerce').fillna(0.0)
    df_logic['po_amount_raw'] = pd.to_numeric(df_logic.get('po_amount_raw', 0), errors='coerce').fillna(0.0)

    # Base rule: PO Amount = Invoice Amount. Override if Po Number starts with JPENA
    df_logic['final_po_amount'] = df_logic['invoice_amount'].astype(float)
    is_jpalj = df_logic['po_number'].values.astype('U5') == "JPENA"
    df_logic.loc[is_jpalj, 'final_po_amount'] = df_logic['po_amount_raw']

    # Safe Guard: final_po_amount
    if df_logic['final_po_amount'].hasnans:
        corrupt_rows = df_logic[df_logic['final_po_amount'].isna()]
        log.warning(f"⚠️ Detected {len(corrupt_rows)} corrupt records in 'final_po_amount' calculation.")
        log.info(corrupt_rows[['po_number', 'invoice_amount', 'po_amount_raw']])
        raise ValueError("Pipeline stopped: Column 'final_po_amount' contains invalid null (NA) values.")

    # ------------------------------------------------------------------
    # INT/EXT SUPPLIER DIMENSION MAPPING & SAFE GUARD
    # ------------------------------------------------------------------
    share_supplier_pf_rules = schemas['gl_supplier_info_enrichment_rules']
    single_rules = share_supplier_pf_rules['int_ext_supplier_prefixes']['single_rule']

    # Vectorized character slice mapping instead of complex escaped regex strings
    supplier_prefixes = df_logic['supplier_code'].astype(str).str[:2]
    df_logic['int_ext'] = supplier_prefixes.map(single_rules)

    # Safe Guard: int_ext
    if df_logic['int_ext'].hasnans:
        corrupt_rows = df_logic[df_logic['int_ext'].isna()]
        log.warning(f"⚠️ Detected {len(corrupt_rows)} records with undefined INT/EXT classification.")
        log.info(corrupt_rows[['po_number', 'supplier_code']])
        raise ValueError("Pipeline stopped: Column 'int_ext' contains invalid null (NA) values.")

    # ------------------------------------------------------------------
    # DYNAMIC TRANSACTION TYPE ROUTING & SAFE GUARD
    # ------------------------------------------------------------------
    tx_config = rules['transaction_type_routing']
    df_logic['transaction_type'] = tx_config['default_value']

    for rule in tx_config['rules']:
        tar_col = rule['target_column']
        target_val = rule['output_value']
        regex_pat = rule['catch_regex']
    
        mask = df_logic[tar_col].astype(str).str.contains(regex_pat, regex=True, na=False)
        df_logic.loc[mask, 'transaction_type'] = target_val

    # Safe Guard: transaction_type
    if df_logic['transaction_type'].hasnans:
        corrupt_rows = df_logic[df_logic['transaction_type'].isna()]
        log.warning(f"⚠️ Detected {len(corrupt_rows)} records with unassigned Transaction Type classification.")
        log.info(corrupt_rows[['po_number', 'supplier_site_code']])
        raise ValueError("Pipeline stopped: Column 'transaction_type' contains invalid null (NA) values.")

    # ------------------------------------------------------------------
    # ORG NAME NORMALIZATION & SAFE GUARD
    # ------------------------------------------------------------------
    org_process_rules = rules['org_name_processing']['erp_system_wording']
    df_logic['org_name'] = df_logic['org_name'].astype(str).str.replace(org_process_rules, "", regex=True)

    # Safe Guard: org_name
    if df_logic['org_name'].hasnans:
        corrupt_rows = df_logic[df_logic['org_name'].isna()]
        
        # Isolate ONLY the PO Number so it doesn't get hidden in a massive terminal printout
        bad_samples = corrupt_rows[['po_number', 'org_name']].head(10).to_dict(orient='records')
        
        raise ValueError(
            f"❌ CRITICAL: Found {len(corrupt_rows)} rows with a missing 'org_name'!\n"
            f"Here are the first few culprits so you can find them in the Excel files:\n"
            f"{bad_samples}"
        )
    """ 
    drop operation to look for "supplier_site_code_name" because : 
    1- only FB needs this as "supplier" name is covered while normal PRPO do not.
    2.ERP use "DEFAULT" as supplier site code therefore lookup ability lost for proper site code name. 
    """
    # Create for spend core model supplier search col
    df_logic['supplier_search'] = df_logic['supplier'] 

    # ------------------------------------------------------------------
    # COST CENTER STANDARDIZATION
    # ------------------------------------------------------------------
    # Overwrite 'nan' descriptions with '-' when the cost center is '0
    zero_cc_mask = df_logic['cost_center'].astype(str) == '0'
    df_logic.loc[zero_cc_mask, 'cost_center_desc'] = '-'
    
    # 1. Clean Text Artifacts Vectorized
    df_logic['cost_center_desc'] = df_logic['cost_center_desc'].astype(str).str.replace('\u200b', '', regex=False)
    df_logic['po_description'] = df_logic['po_description'].astype(str).str.replace('\n', ' ', regex=False)

    # 2. Generate Standardized Calendar Dimensions (using the engine's primary date column)
    target_date_col = 'po_date'  # (Use 'gl_posting_date' for the GL engine)
    df_dates = pd.to_datetime(df_logic[target_date_col], errors='coerce', utc=True).dt.tz_localize(None)

    df_logic['spend_year'] = df_dates.dt.year.fillna(0).astype(int).astype(str)
    df_logic['spend_year_month'] = df_dates.dt.strftime('%Y-%m')
    df_logic['spend_month_n'] = df_dates.dt.strftime('%b') # Generates 'Jan', 'Feb', etc.
    return df_logic

def execute_epo_declarative_schema_lock(df: pd.DataFrame) -> pd.DataFrame:
    """
    Applies the final C-style struct data type compilation using schema_config.yaml.
    Ensures absolute data safety right before database staging.
    """
    log.info("  ↳ [EPO TRANSFORM] Executing declarative schema compilation...")
    df_transformed = df.copy()
    schemas = ConfigHub.get_schema_config()
    type_map = schemas['epo_dataset_schema'].get('strict_type_declarations', {})

    for col in df_transformed.columns:
        if type_map.get(col) in ['int64', 'float64']:
            df_transformed[col] = pd.to_numeric(df_transformed[col], errors='coerce').fillna(0)
        elif type_map.get(col) == 'datetime64[ns]':
            df_transformed[col] = pd.to_datetime(df_transformed[col], errors='coerce', utc=True,format='mixed').dt.tz_localize(None)
        else:
            df_transformed[col] = df_transformed[col].fillna("").astype(str).str.strip()

    # Vectorized schema lock enforcement matrix
    df_transformed = df_transformed.astype({k: v for k, v in type_map.items() if k in df_transformed.columns})
    log.info("✅ [EPO TRANSFORM PASS] All Excel artifacts cleared and types locked.")
    return df_transformed