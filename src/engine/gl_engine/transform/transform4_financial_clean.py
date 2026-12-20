# src/engine/gl_engine/confidential_guard_gl.py
import logging

import pandas as pd

from src.utils.config_loader import ConfigHub

log = logging.getLogger(__name__)


def apply_gl_confidential_guards(gl_df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    Applies financial confidentiality masks and compliance filters.
    Strictly adheres to the isolation design: Physically cuts out the "AD" group 
    first to prevent rule contamination, processes exclusions, and regroups at the end.
    
    Returns:
        tuple: (final_clean_gl_df, remove_db)
    """
    log.info("\n🔒 [GL CONFIDENTIAL GUARD] Initiating security scrubbing algorithms...")
    df = gl_df.copy()
    schemas = ConfigHub.get_schema_config()
    rules = schemas['gl_confidential_guard_rules']
    
    # ------------------------------------------------------------------
    # STEP 1: PHYSICAL ISOLATION WALL — CUT OUT THE "AD" GROUP
    # ------------------------------------------------------------------
    # Separate the data into two isolated dataframes in memory
    is_ad_row = df['ap_number'].astype(str).str.startswith('AD', na=False)
    
    ad_group_df = df[is_ad_row].copy()    # Protected workspace
    working_df = df[~is_ad_row].copy()   # Active evaluation workspace
    
    log.info(f"  ↳ Isolated {len(ad_group_df)} 'AD' rows into the protection zone.")

    # ------------------------------------------------------------------
    # STEP 2: EVALUATE WELFARE EXCLUSIONS (On Working Workspace Only)
    # ------------------------------------------------------------------
    wf = rules['welfare_exclusions']
    
    # Rule 12: Dealer / Welfare Bonus Mask
    mask_r12 = (
        working_df['description'].astype(str).str.contains(wf['dealer_bonus']['description_regex'], regex=True, na=False) &
        working_df['account_name'].astype(str).str.contains(wf['dealer_bonus']['account_regex'], regex=True, na=False)
    )
    
    # Blacklisted standard account descriptions
    mask_blacklist = working_df['account_name'].astype(str).isin(wf['account_desc_blacklist'])
    
    # Rule 14: HR Payroll Leakage Mask
    mask_r14 = (
        working_df['supplier_code'].astype(str).str.contains(wf['payroll_leakage']['supplier_code_regex'], regex=True, na=False) &
        working_df['description'].astype(str).str.contains(wf['payroll_leakage']['description_regex'], regex=True, na=False) &
        working_df['account_name'].astype(str).str.contains(wf['payroll_leakage']['account_regex'], regex=True, na=False)
    )
    
    # Invention Rewards Mask
    mask_invention = (
        working_df['account_name'].astype(str).str.contains(wf['invention_rewards']['account_regex'], regex=True, na=False) &
        working_df['description'].astype(str).str.contains(wf['invention_rewards']['description_regex'], regex=True, na=False)
    )
    
    # Home Site Separation
    mask_home_retire = (
        working_df['description'].astype(str).str.contains(wf['home_retirement']['description_regex'], regex=True, na=False) &
        (working_df['supplier_site_code'].astype(str) == wf['home_retirement']['site_code_match'])
    )
    
    layer1_removal_mask = mask_r12 | mask_blacklist | mask_r14 | mask_invention | mask_home_retire

    # ------------------------------------------------------------------
    # STEP 3: EVALUATE HR RECRUITING EXCLUSIONS (On Working Workspace Only)
    # ------------------------------------------------------------------
    hr = rules['hr_recruiting_rules']
    agency_pattern = "|".join(hr['agency_keywords'])
    
    # Base validation rule: row must not match the whitelisted site code
    not_whitelisted_site = (working_df['supplier_site_code'].astype(str) != hr['site_code_whitelist'])
    
    # Sub-mask A: Description matches recruitment terms
    hr_mask_a = not_whitelisted_site & working_df['description'].astype(str).str.contains(hr['description_regex'], regex=True, na=False)
    
    # Sub-mask B: Supplier name matches tracking keywords after scrubbing text
    scrubbed_site_name = (
        working_df['supplier_site_code_name']
        .astype(str)
        .str.replace(r"\(カ|カ\)|\|（カ）|\(ド|\(株\).*", "", regex=True)
    )
    hr_mask_b = not_whitelisted_site & scrubbed_site_name.str.contains(agency_pattern, regex=True, na=False)
    
    layer2_removal_mask = hr_mask_a | hr_mask_b

    # ------------------------------------------------------------------
    # STEP 4: SEGREGATE EXCLUSIONS & BUILD THE REMOVE AUDIT DB
    # ------------------------------------------------------------------
    total_removal_mask = (layer1_removal_mask | layer2_removal_mask)
    
    # Capture the audit dataset for tracking purposes
    remove_db = working_df[total_removal_mask].copy()
    
    # Extract the clean records from the working workspace
    clean_working_df = working_df[~total_removal_mask].copy()

    # ------------------------------------------------------------------
    # STEP 5: APPLY DESCRIPTION MASKING OVERRIDES
    # ------------------------------------------------------------------
    clean_scrubbed_site_name = (
        clean_working_df['supplier_site_code_name']
        .astype(str)
        .str.replace(r"\(カ|カ\)|\|（カ）|\(ド|\(株\).*", "", regex=True)
    )
    is_agency_row = clean_scrubbed_site_name.str.contains(agency_pattern, regex=True, na=False)
    
    for override in hr['masking_overrides']:
        match_acct_pat = override['match_account_regex']
        new_desc = override['set_description']
        
        override_mask = is_agency_row & clean_working_df['account_name'].astype(str).str.contains(match_acct_pat, regex=True, na=False)
        clean_working_df.loc[override_mask, 'description'] = new_desc

    # ------------------------------------------------------------------
    # STEP 6: REGROUP WEAVE — APPEND PROTECTED "AD" ROWS BACK
    # ------------------------------------------------------------------
    # Recombine the untouched AD group with our scrubbed clean entries
    # Identical to your R data.table `rbindlist()` step
    final_clean_df = pd.concat([clean_working_df, ad_group_df], ignore_index=True)
    
    log.info(f"  ↳ Isolation complete: Secured {len(final_clean_df)} rows for production | {len(remove_db)} rows isolated for audit.")
    log.info("✅ [PASS] Financial confidential guards applied successfully via physical group segregation.")
    
    return final_clean_df, remove_db