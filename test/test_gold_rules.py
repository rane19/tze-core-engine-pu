import pandas as pd
import pytest

from src.utils.config_loader import ConfigHub
from src.utils.gold_rules import (
    derive_category_code,
    find_unmapped_codes,
    normalize_material_code,
    validate_category_code,
)

GOLD = ConfigHub.get_schema_config_gold()
CAT_RULES = GOLD["category_code_rules"]


def _category(material_codes, tx_types):
    df = pd.DataFrame({"Material Code": material_codes, "Transaction Type": tx_types})
    df["Material Code"] = normalize_material_code(df["Material Code"])
    return derive_category_code(df, CAT_RULES)["Category Code"].tolist()


def test_category_code_keeps_orion_and_vega_codes():
    assert _category(["HC0101000", "AC93009301-01"], ["PRPO", "PRPO"]) == ["HC0101000", "AC93009301-01"]


def test_category_code_code_wins_over_gasnet():
    """Agreed precedence: a real HC/AC code beats the GASNET gas-sourcing fallback."""
    assert _category(["HC0201000"], ["GASNET"]) == ["HC0201000"]


def test_category_code_gasnet_without_code_is_gas_sourcing():
    assert _category([None, ""], ["GASNET", "GASNET"]) == ["gas-sourcing", "gas-sourcing"]


def test_category_code_gl_j_codes_null_and_blank_become_dash():
    """GL item_code often holds 'Jxxx' codes: they are not category codes -> '-'."""
    assert _category(["J0012345", None, "", "  "], ["FB", "PRPO", "ER", "ADJUST"]) == ["-", "-", "-", "-"]


def test_category_code_trims_and_uppercases():
    assert _category([" hc0101000 "], ["PRPO"]) == ["HC0101000"]


def test_material_code_raw_value_kept_and_blank_is_null():
    s = normalize_material_code(pd.Series([" J001 ", "", None]))
    assert s.iloc[0] == "J001"
    assert s.iloc[1:].isna().all()


def test_category_code_never_null():
    df = pd.DataFrame({"Material Code": [None] * 3, "Transaction Type": [None, "PRPO", "GASNET"]})
    out = derive_category_code(df, CAT_RULES)
    validate_category_code(out, CAT_RULES)  # must not raise
    assert out["Category Code"].notna().all()


def test_validate_category_code_stops_on_bad_value():
    df = pd.DataFrame({"Category Code": ["HC0101000", "junk", None]})
    with pytest.raises(ValueError, match="NULL/invalid"):
        validate_category_code(df, CAT_RULES)


def test_find_unmapped_codes_reports_codes_missing_from_master():
    df = pd.DataFrame({"Category Code": ["HC0101000", "HC9999999", "HC9999999", "-", "gas-sourcing"]})
    unmapped = find_unmapped_codes(df, CAT_RULES, {"HC0101000"})
    assert unmapped.to_dict() == {"HC9999999": 2}
