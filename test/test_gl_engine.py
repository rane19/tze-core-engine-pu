import pandas as pd

from src.engine.gl_engine.transform.transform3_basic_proceed import (
    transform_gl_basic_proceed,
)


def test_gl_employee_reimbursement_routing_and_privacy():
    """
    BUSINESS & ENGINEERING CONTEXT:
    -------------------------------
    1. ROUTING: AP numbers starting with '^BP' or '^JPN' represent confidential 
       Employee Reimbursements (ER). They MUST route to 'ER' so financial reports 
       don't misclassify personal expense claims as external vendor purchasing.
       
    2. SAFEGUARD: Unmapped or null transaction types MUST NEVER leak into the Gold Layer.
    """
    # 1. ARRANGE: Replicate raw GL drop-zone edge cases
    gl_sample_data = {
        'ap_number': [
            'JPN-202107-0594-01',  
            'BP-99812-X',          
            'OS-88210-99',         
            'UNKNOWN-9999'         
        ],
        'ap_amount': [5909.0, 3636.0, 12000.0, 500.0],
        # Add the missing columns required by the function
        'org_code': ['ORG1', 'ORG2', 'ORG3', 'ORG4'],
        'project_code': ['PRJ1', 'PRJ2', 'PRJ3', 'PRJ4'],
        'account_name': ['ACC1', 'ACC2', 'ACC3', 'ACC4'],
        'gl_posting_date': ['2021-01-01', '2021-01-02', '2021-01-03', '2021-01-04']
    }
    raw_df = pd.DataFrame(gl_sample_data)

    # 2. ACT: Execute GL business transformation
    transformed_df = transform_gl_basic_proceed(raw_df)

    # 3. ASSERT: Check exact business output classifications
    
    # Check JPN prefix -> ER
    jpn_row = transformed_df[transformed_df['ap_number'] == 'JPN-202107-0594-01']
    assert jpn_row['transaction_type'].values[0] == 'ER', \
        "Business Rule Violation: 'JPN' prefix failed to route to 'ER'!"

    # Check BP prefix -> ER
    bp_row = transformed_df[transformed_df['ap_number'] == 'BP-99812-X']
    assert bp_row['transaction_type'].values[0] == 'ER', \
        "Business Rule Violation: 'BP' prefix failed to route to 'ER'!"

    # Check Default Fallback
    unknown_row = transformed_df[transformed_df['ap_number'] == 'UNKNOWN-9999']
    assert unknown_row['transaction_type'].values[0] == 'FB', \
        "Fallback Rule Violation: Unrecognized AP prefix did not route to default 'FB'!"

    # Zero Null Check
    assert transformed_df['transaction_type'].isna().sum() == 0, \
        "Data Integrity Failure: Found NaN values in 'transaction_type'!"