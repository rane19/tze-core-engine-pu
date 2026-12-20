import pandas as pd
import pytest

from src.engine.epo_engine.transform.transform1_epo_basic import (
    execute_epo_declarative_schema_lock,
)


def test_po():
    """
    BUSINESS & ENGINEERING CONTEXT:
    -------------------------------
    Excel exports from legacy ERP systems frequently export dates with mixed timezone 
    metadata across different rows (e.g., UTC+0, UTC+9, and timezone-naive strings).
    
    Standard `pd.to_datetime()` crashes with `ValueError: Mixed timezones detected`.
    We handle this by forcing `utc=True` during parsing and then stripping timezone 
    info via `.dt.tz_localize(None)` to keep dates DuckDB and Parquet native.
    
    DO NOT REMOVE `utc=True` OR `.dt.tz_localize(None)` FROM `execute_epo_declarative_schema_lock`!
    """
    messy_date_data = {
        'po_number': ['PO-001', 'PO-002', 'PO-003'],
        'po_date': [
            '2021-05-15 00:00:00+09:00',  # JST timezone string from Excel
            '2021-05-15 00:00:00Z',       # UTC string
            '2021-05-15'                  # Naive string
        ]
    }
    raw_df = pd.DataFrame(messy_date_data)

    # Act Pass the schema
    try:
        transformed_df = execute_epo_declarative_schema_lock(raw_df)
    except ValueError as e:
        pytest.fail(f"CRITICAL: Schema lock crashed on mixed timezone dates! Error: {e}")
    # B
    assert transformed_df['po_date'].dtype == 'datetime64[ns]',\
        f"Expected timezone-naive 'datetime64[ns]', but got {transformed_df['po_date'].dtype}"
    #  A
    assert transformed_df['po_date'].isna().sum() == 0, \
        "Timezone parsing caused valid date values to become NaT/Null!"