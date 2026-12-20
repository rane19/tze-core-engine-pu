# src/engine/gl_engine/basic_proceed_gl.py
import logging

import pandas as pd

from src.utils.config_loader import ConfigHub

log = logging.getLogger(__name__)


def transform_gl_basic_proceed(gl_df: pd.DataFrame) -> pd.DataFrame:
    """
    Executes transaction grouping filters, PO type classifications, 
    entity name mappings, and structural CAPEX/OPEX routing.
    
    Expected Position: Runs as the third transformation stage in the main pipeline.
    """
    log.info("\n⚙️ [GL BASIC PROCEED] Initiating core ledger transformation vectors...")
    df = gl_df.copy()
    schemas = ConfigHub.get_schema_config()
    rules = schemas['gl_basic_proceed_rules']
    
    # Adhering strictly to your gl_column_name_mapping configuration:
    # `Org Name`             -> org_code
    # `AP番号`               -> ap_number (Used as PO matching source)
    # `金額`                 -> amount
    # `ﾌﾟﾛｼﾞｪｸﾄ`             -> project_code
    # `勘定名称`             -> account_name
    
    # ------------------------------------------------------------------
    # STEP 1: Remove Net-Zero Amount Transaction Groups (R Group Filter)
    # ------------------------------------------------------------------
    # Build compound key to defend against manual rule contamination
    df['key_gl'] = df['org_code'].astype(str) + df['ap_number'].astype(str)
    
    # Calculate group-by sums to find clusters where net amount cancels out to 0
    group_sums = df.groupby('key_gl')['ap_amount'].transform('sum')
    
    # Filter out only groups whose total net transaction sum is exactly 0
    # Equal to your R filter: GL_MX[!KEY_GL %in% REMOVE_GROUP[V1==TRUE]$KEY_GL]
    df = df[group_sums != 0].copy()
    
    # FIXED: Standalone drop execution completely deletes the column without destroying df
    df.drop(columns=['key_gl'], inplace=True, errors='ignore')
    # STEP 1.5 : Create "Po Amount" col
    df['po_amount'] = df['ap_amount']
    # ------------------------------------------------------------------
    # STEP 2: Configuration-Driven Transaction Type Routing
    # ------------------------------------------------------------------
    tx_config = rules['transaction_type_routing']
    df['transaction_type'] = tx_config['default_value']
    
    for rule in tx_config['rules']:
        target_val = rule['output_value']
        regex_pat = rule['po_regex']
        
        # Vectorized prefix evaluation across incoming AP transaction sequences
        po_mask = df['ap_number'].astype(str).str.contains(regex_pat, regex=True, na=False)
        df.loc[po_mask, 'transaction_type'] = target_val

    # Safety Check: Enforce strict financial tracking compliance
    df_transaction_type_na_check = df[df['transaction_type'].isna()]
    if not df_transaction_type_na_check.empty:
        corrupted_samples_ty = df_transaction_type_na_check[['ap_number', 'org_code', 'project_code', 'account_name']].head(5).to_dict(orient='records')
        raise ValueError(
            f"❌ CRITICAL Transaction Type Tagging FAILURE: Found ledger records missing mandatory 'df_transaction_type_na_check' classification!\n"
            f"Corrupted row samples: {corrupted_samples_ty}"
        )

    log.info("✅ [PASS] Transaction Type tagging vectors locked.")
    # ------------------------------------------------------------------
    # STEP 3: Organization Name Simplification Maps
    # ------------------------------------------------------------------
    org_maps = rules['org_name_mapping']
    for pattern, shorthand in org_maps.items():
        org_mask = df['org_code'].astype(str).str.contains(pattern, na=False)
        df.loc[org_mask, 'org_name'] = shorthand

    # ------------------------------------------------------------------
    # STEP 4: Financial Proceed Routing (CAPEX vs OPEX)
    # ------------------------------------------------------------------
    fin_config = rules['financial_proceed_rules']
    df['opex_capex'] = fin_config['default_value']
    
    capex_rules = fin_config['capex_conditions']
    proj_regex = capex_rules['project_code_regex']
    acct_regex = capex_rules['account_name_regex']
    
    # Vectorized check: Row is CAPEX if Project matches regex OR Account Name contains targeted kanji
    capex_mask = (
        df['project_code'].astype(str).str.contains(proj_regex, regex=True, na=False) |
        df['account_name'].astype(str).str.contains(acct_regex, regex=True, na=False)
    )
    df.loc[capex_mask, 'opex_capex'] = "CAPEX"

    # ------------------------------------------------------------------
    # STEP 5: Industrial Integrity Gates & Conditional Stops
    # ------------------------------------------------------------------
    # Safety Check: Enforce strict financial tracking compliance
    df_na_check = df[df['opex_capex'].isna()]
    if not df_na_check.empty:
        corrupted_samples = df_na_check[['ap_number', 'org_code', 'project_code', 'account_name']].head(5).to_dict(orient='records')
        raise ValueError(
            f"❌ CRITICAL FINANCIAL PROCESSING FAILURE: Found ledger records missing mandatory 'OPEX/CAPEX' classification!\n"
            f"Corrupted row samples: {corrupted_samples}"
        )

    log.info("✅ [PASS] Transaction filters and financial routing vectors locked.")
    # Add this near the end of your transformation logic before the schema lock/upsert

    # 1. Generate Standardized Calendar Dimensions (using the engine's primary date column)
    target_date_col = 'gl_posting_date'  # (Use 'gl_posting_date' for the GL engine)
    df_dates = pd.to_datetime(df[target_date_col], errors='coerce')

    df['spend_year'] = df_dates.dt.year.fillna(0).astype(int).astype(str)
    df['spend_year_month'] = df_dates.dt.strftime('%Y-%m')
    df['spend_month_n'] = df_dates.dt.strftime('%b') # Generates 'Jan', 'Feb', etc.
    return df

def lookup_and_report_gl_projects(gl_df: pd.DataFrame, project_master_df: pd.DataFrame) -> pd.DataFrame:
    """
    Enrichment Stage: Performs lookups on project codes in the GL stream using the Project Master.
    Does not crash on mismatch; instead, leaves NA values and prints a precise diagnostic 
    detailing how many rows and unique codes are unregistered.
    """
    log.info("\n🔍 [GL PROJECT LOOKUP] Aligning transaction project codes to registered descriptions...")
    df = gl_df.copy()
    
    # Force alignment to string
    df['project_code'] = df['project_code'].fillna("non-project").astype(str).str.strip()
    project_master_df['project_code'] = project_master_df['project_code'].astype(str).str.strip()
    
    # Left join onto master
    master_lookup = project_master_df[['project_code', 'project_code_desc']].drop_duplicates(subset=['project_code'])
    df = df.merge(master_lookup, on='project_code', how='left')
    
    # If the transaction contains a real project code (not "non-project") but has no description, identify the gaps
    real_projects_mask = (df['project_code'] != "non-project") & (df['project_code'] != "")
    unmapped_mask = real_projects_mask & (df['project_code_desc'].isna() | (df['project_code_desc'] == ""))
    
    if unmapped_mask.any():
        unmapped_df = df[unmapped_mask]
        unmapped_count = len(unmapped_df)
        unmapped_unique_codes = unmapped_df['project_code'].unique()
        
        log.warning("⚠️  [GL REPORT] Unregistered Project Code(s) Detected!")
        log.info(f"   • Unmapped transaction rows: {unmapped_count:,}")
        log.info(f"   • Unmapped unique project codes: {len(unmapped_unique_codes)} {list(unmapped_unique_codes)}")
        log.info("   • Recommendation: Please register these project descriptions in the Project Code Master.")
    else:
        log.info("✅ [GL REPORT] All active project codes successfully aligned to registered descriptions!")
        
    return df