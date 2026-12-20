# src/engine/epo_engine/transform/transform2_project_lookup.py
import logging

import pandas as pd

log = logging.getLogger(__name__)


def lookup_and_report_epo_budgets(epo_df: pd.DataFrame, project_master_df: pd.DataFrame) -> pd.DataFrame:
    """
    Independent Stage: Align EPO 'budget_number' to the Project Master to retrieve descriptions.
    Leaves NAs in place of gaps and prints a clear diagnostic summary of unmapped codes.
    """
    log.info("\n🔍 [EPO BUDGET LOOKUP] Aligning transaction budget numbers to project master registrations...")
    df = epo_df.copy()
    
    # Clean input columns
    df['budget_number'] = df['budget_number'].fillna("non-project").astype(str).str.strip()
    project_master_df['project_code'] = project_master_df['project_code'].astype(str).str.strip()
    
    # Prepare project master lookup map
    master_lookup = project_master_df[['project_code', 'project_code_desc']].drop_duplicates(subset=['project_code'])
    master_lookup = master_lookup.rename(columns={
        'project_code': 'budget_number',
        'project_code_desc': 'budget_lookup_desc'
    })
    
    # Left join to enrich description
    df = df.merge(master_lookup, on='budget_number', how='left')
    
    # Combine existing raw description with lookup description as a safe fallback
    df['budget_number_desc'] = df['budget_number_desc'].fillna(df['budget_lookup_desc'])
    df = df.drop(columns=['budget_lookup_desc'], errors='ignore')
    
    # Track matching gaps
    real_budgets_mask = (df['budget_number'] != "non-project") & (df['budget_number'] != "")
    unmapped_mask = real_budgets_mask & (df['budget_number_desc'].isna() | (df['budget_number_desc'] == ""))
    
    if unmapped_mask.any():
        unmapped_df = df[unmapped_mask]
        unmapped_count = len(unmapped_df)
        unmapped_unique_budgets = unmapped_df['budget_number'].unique()
        
        log.warning("⚠️  [EPO REPORT] Unregistered Budget/Project Code(s) Detected!")
        log.info(f"   • Unmapped transaction rows: {unmapped_count:,}")
        log.info(f"   • Unmapped unique budget numbers: {len(unmapped_unique_budgets)} {list(unmapped_unique_budgets)}")
        log.info("   • Recommendation: Please register these budget numbers/project descriptions in the Project Code Master.")
    else:
        log.info("✅ [EPO REPORT] All active budget codes successfully aligned to registered descriptions!")
        
    return df