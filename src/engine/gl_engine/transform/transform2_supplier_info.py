# src/engine/gl_engine/enrich_gl.py
import logging

import numpy as np
import pandas as pd

from src.utils.config_loader import ConfigHub

log = logging.getLogger(__name__)


def enrich_gl_supplier_dimensions(gl_df: pd.DataFrame, supplier_master_df: pd.DataFrame) -> pd.DataFrame:
    """
    Executes relational join mappings, employee claims fallback routing, 
    and regulatory internal/external accounting classifications based entirely on
    centralized configuration matrix definitions.
    
    Safety Rules: Follows the compound supplier_site_code mapping pattern to defend 
    against operational supplier site code reuse. No premature dropping applied.
    """
    log.info("\n🧪 [GL ENRICHMENT] Initiating supplier master relational mapping...")
    df = gl_df.copy()
    schemas = ConfigHub.get_schema_config()
    rules = schemas['gl_supplier_info_enrichment_rules']
    
    # ------------------------------------------------------------------
    # STEP 1: Generate Compound Match IDs (No subset dropping)
    # ------------------------------------------------------------------
    log.info("  ↳ Lookup General Supplier Master...")
    # Isolate required reference dimensions out of the incoming master dataset
    master_clean = supplier_master_df[['supplier_site_code', 'supplier_code', 'supplier', 'payment_term']].copy()
    
    # Remove duplicates only if the entire row matrix is completely identical
    master_clean = master_clean.drop_duplicates().reset_index(drop=True)
    
    # ------------------------------------------------------------------
    # STEP 2: Bifurcated Vector Left-Join Lookup (Defend against Cartesian Explosion)
    # ------------------------------------------------------------------
    lookup_columns = ['supplier_site_code', 'supplier_code', 'supplier', 'payment_term']

    # 1. Split GL data into Normal vs DEFAULT_SITE streams
    mask_default = df['supplier_site_code'] == 'DEFAULT_SITE'
    df_normal = df[~mask_default].copy()
    df_default = df[mask_default].copy()

    # 2. NORMAL LOOKUP: Join purely by 'supplier_site_code'
    df_normal_merged = df_normal.merge(
        master_clean[lookup_columns], 
        on='supplier_site_code', 
        how='left', 
        suffixes=('_raw', '')
    )

    # 3. FALLBACK LOOKUP: Join strictly by BOTH 'supplier_site_code' AND 'supplier' name
    # We leave the master data exactly as it is. 
    df_default_merged = df_default.merge(
        master_clean[lookup_columns], 
        on=['supplier_site_code', 'supplier'], 
        how='left', 
        suffixes=('_raw', '')
    )

    # 4. Recombine the separated streams back into the main pipeline
    df = pd.concat([df_normal_merged, df_default_merged], ignore_index=True)

    # 5. Cleanup raw suffixes
    if 'supplier_raw' in df.columns:
        df['supplier'] = df['supplier'].fillna(df['supplier_raw'])
        df = df.drop(columns=['supplier_raw'], errors='ignore')
        
    # ------------------------------------------------------------------
    # STEP 2.5: Deletion Supplier Corrections
    # ------------------------------------------------------------------
    log.info("  ↳ Applying deletion supplier code corrections...")
    deletion_supplier_correction_rules = rules.get('deletion_supplier_rules',[])
    for rule in deletion_supplier_correction_rules :
        supplier_code_output, payment_term_output = rule['output_value'][0] , rule['output_value'][1]

        regex_hit = rule['supplier_name_regex_key_word'] 

        deletion_supplier_mask = (df['supplier'].str.contains(regex_hit, regex=True, na=False) & df['supplier_code'].isna())

        df.loc[deletion_supplier_mask, 'supplier_code'] = supplier_code_output
        df.loc[deletion_supplier_mask, 'payment_term'] = payment_term_output

    # ------------------------------------------------------------------
    # 2.6. Hardcoded Ext/Int Corrections (Applied First)
    # ------------------------------------------------------------------
    log.info("  ↳ Applying hardcoded supplier code corrections...")
    hardcoded_rules = rules.get('hardcoded_supplier_code_correction_rule', [])
    
    # Safety catch: If YAML is a single dict instead of a list, convert it to a list
    for hard_correct in hardcoded_rules:
        target_code = hard_correct.get('target_supplier_code')
        correct_code = hard_correct.get('correct_supplier_code')

        if target_code and correct_code:
            al_korea_mask = df['supplier_code'].astype(str).str.contains(target_code, na=False)
            if al_korea_mask.any():
                df.loc[al_korea_mask, 'supplier_code'] = correct_code

    # ------------------------------------------------------------------
    # STEP 2.7: Abstracted Operational Fallback Routing (With Name Concatenation)
    # ------------------------------------------------------------------
    log.info("  ↳ Executing configuration-driven fallback routing & name concatenation...")
    fallback_rules = rules.get('operational_fallback_rules', {})
    
    # A. Dynamically process employee claims rules array
    for rule in fallback_rules.get('claims_routing', []):
        supplier_target_value = rule['supplier_target_value']
        supplier_code_target_value = rule['supplier_code_target_value']
        concat_prefix = rule.get('concat_prefix')
        ap_regex = rule['ap_number_regex']
        site_match = rule['site_code_match']
        
        # Build the vector routing mask dynamically
        mask = df['ap_number'].astype(str).str.contains(ap_regex, regex=True, na=False)
        if site_match is not None:
            mask = mask & (df['supplier_site_code'] == site_match)
            
        if mask.any():
            original_employee_names = df.loc[mask, 'supplier'].astype(str)
            df.loc[mask, ['supplier']] = supplier_target_value 
            df.loc[mask, ['supplier_code']] = supplier_code_target_value

            if concat_prefix and 'supplier_site_code_name' in df.columns:
                df.loc[mask, 'supplier_site_code_name'] = concat_prefix + original_employee_names

    # Initialize destination accounting dimension column
    df['INT/EXT'] = np.nan

    # ------------------------------------------------------------------
    # STEP 3: Single Rule Prefix Slicing Maps (Cleaned & Direct)
    # ------------------------------------------------------------------
    single_rules = rules['int_ext_supplier_prefixes']['single_rule']
    
    # Vectorized character slice mapping instead of complex escaped regex strings
    supplier_prefixes = df['supplier_code'].astype(str).str[:2]    
    df['INT/EXT'] = supplier_prefixes.map(single_rules)

    # ------------------------------------------------------------------
    # STEP 4: Multi-Variable Overlay (FB-SC Mapping)
    # ------------------------------------------------------------------
    multi_rules = rules['int_ext_supplier_prefixes'].get('multi_rule', [])
    for rule in multi_rules:
        target_value = rule['output_values']
        code_prefix = rule['supplier_code_prefix']
        name_regex = rule['supplier_name_key_word']
        
        multi_mask = (
            df['supplier_code'].astype(str).str.startswith(code_prefix, na=False) &
            df['supplier'].astype(str).str.contains(name_regex, regex=True, na=False)
        )
        df.loc[multi_mask, 'INT/EXT'] = target_value

    # ------------------------------------------------------------------
    # STEP 5: Exceptional Acquisition Windows
    # ------------------------------------------------------------------
    exceptional_rules = rules['int_ext_supplier_prefixes'].get('exceptional_rule', [])
    if 'gl_posting_date' in df.columns and exceptional_rules:
        spend_years = pd.to_datetime(df['gl_posting_date'], errors='coerce').dt.year.astype(str)
        
        for rule in exceptional_rules:
            out_type, out_code = rule['output_values'][0], rule['output_values'][1]
            name_target = rule['supplier_name_key_word']
            excluded_years = rule['exclude_years']
            
            exception_mask = (
                df['supplier'].astype(str).str.contains(name_target, na=False) & 
                (~spend_years.isin(excluded_years))
            )
            df.loc[exception_mask, 'supplier_code'] = out_code
            df.loc[exception_mask, 'INT/EXT'] = out_type

    # Final fill INT/EXT and payment term - static site overrides matrix
    for override in fallback_rules.get('site_code_overrides', []):
        match_site = override['match_site_code']
        assignments = override['assignments']
        
        site_mask = (df['supplier_site_code'] == match_site)
        for target_col, assign_val in assignments.items():
                df.loc[site_mask, target_col] = assign_val

    # ------------------------------------------------------------------
    # STEP 6: Industrial Integrity Gates & Conditional Stops
    # ------------------------------------------------------------------
    log.info("=== STARTING DATA VALIDATION ===")
    validation_failed = False
    
    # Guard 1: Fast Check & Stop if master look up has NA
    check_columns = ['supplier_code', 'payment_term']
    
    for col in check_columns:
        if col == 'payment_term':
            # Exclude rows where site code is 'HOME' from the NA check for payment_term
            invalid_mask = df[col].isna() & (df['supplier_site_code'].astype(str) != 'HOME')
        else:
            invalid_mask = df[col].isna()

        if invalid_mask.any():
            validation_failed = True
            corrupt_rows = df[invalid_mask]

            # 1. Group by the unique patterns and count occurrences
            unique_patterns = corrupt_rows.groupby(
                ['supplier', 'supplier_site_code'], 
                dropna=False
            ).size().reset_index(name='error_count')
            
            # Sort so the most frequent missing patterns appear at the top
            unique_patterns = unique_patterns.sort_values(by='error_count', ascending=False).reset_index(drop=True)
            
            # 2. Print the clean summary
            log.warning(f"⚠️ Detected {len(corrupt_rows)} total records containing invalid or missing '{col}'.")
            log.info(f"🔍 [AUDIT] This stems from {len(unique_patterns)} unique unmapped pattern(s):")
            log.info(unique_patterns.to_string())
            log.info("-" * 60)
            log.info(corrupt_rows[['gl_posting_date','ap_number','supplier', 'supplier_code', 'supplier_site_code']].to_string())
            log.info("-" * 60) 

    if validation_failed:
        raise ValueError(
            f"Pipeline stopped: Missing null (NA) values found in columns: {check_columns}. "
            "Please review the console logs printed above for details."
        )
    else:
        log.info("✅ Success: All validated columns are clean!")
        
    # Guard 2: Catch INT & EXT unmapped records that slipped past prefix maps
    df_unmapped = df[df['INT/EXT'].isna()]
    if not df_unmapped.empty:
        log.warning(f"⚠️ Detected {len(df_unmapped)} records with missing 'INT/EXT' classification.")
        
        # 1. Extract strictly the unique Supplier + Supplier Code pairs (Your request!)
        unique_pairs = df_unmapped[['supplier', 'supplier_code']].drop_duplicates().reset_index(drop=True)
        
        # 2. Group by all dimensions to show the full error count breakdown
        bad_patterns = df_unmapped.groupby(
            ['supplier_code', 'supplier', 'supplier_site_code'], 
            dropna=False
        ).size().reset_index(name='error_count')
        bad_patterns = bad_patterns.sort_values(by='error_count', ascending=False).reset_index(drop=True)
        
        log.info("\n🔍 [AUDIT - UNIQUE PAIRS] Unique Supplier and Code combinations missing INT/EXT:")
        log.info(unique_pairs.to_string())
        log.info("-" * 60)
        
        log.info("\n📊 [AUDIT - FULL BREAKDOWN] Complete pattern breakdown with site codes and error counts:")
        log.info(bad_patterns.to_string())
        log.info("-" * 60)
        
        raise ValueError("❌ CRITICAL ENRICHMENT FAILURE: Unmapped prefixes found in INT/EXT classification. Check audit logs above.")

    log.info("✅ [PASS] Relational enrichment and compliance validation matrices locked.")
    return df