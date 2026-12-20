import pandas as pd
import pytest

from src.engine.master_engine.category_master import (
    build_dim_category,
    validate_category_master,
)
from src.utils.config_loader import ConfigHub

RULES = ConfigHub.get_schema_config()["category_master_schema"]


def _raw(rows):
    cols = list(RULES["column_mapping"])
    return pd.DataFrame(rows, columns=cols)


GOOD = [
    ["HC0101000", "A - ENERGY", "F 0100 - Electricity", "0101 - Electricity", "Electricity", "Orion", "DIRECT"],
    ["HC4420000", "O - PROF", "F 4400 - General", "", "Other professional services", "Orion", "INDIRECT"],
    ["AC93009301-01", "B - GAS PRODUCTS", "B9300 - Air Gases", "AC93009301-01 - LOX", "LOX", "Vega", "DIRECT"],
]


def test_valid_master_is_renamed_and_trimmed():
    rows = [r.copy() for r in GOOD]
    rows[0][0] = " HC0101000 "
    df = validate_category_master(_raw(rows), RULES)
    assert list(df.columns) == list(RULES["column_mapping"].values())
    assert df["category_code"].tolist() == ["HC0101000", "HC4420000", "AC93009301-01"]
    assert df.loc[1, "sub_family"] == ""  # blank sub_family is allowed


@pytest.mark.parametrize("mutate, message", [
    (lambda r: r.append(GOOD[0]), "duplicate codes"),
    (lambda r: r[0].__setitem__(5, "Vega"), "prefix vs source_system"),
    (lambda r: r[0].__setitem__(6, "MAYBE"), "spend_type"),
    (lambda r: r[0].__setitem__(1, ""), "blank values"),
    (lambda r: r[0].__setitem__(0, "XX123"), "break pattern"),
])
def test_invalid_master_stops(mutate, message):
    rows = [r.copy() for r in GOOD]
    mutate(rows)
    with pytest.raises(ValueError, match=message):
        validate_category_master(_raw(rows), RULES)


def test_missing_column_stops():
    with pytest.raises(ValueError, match="missing source columns"):
        validate_category_master(_raw(GOOD).drop(columns=["spend_type"]), RULES)


def test_dim_category_adds_members_and_unmapped_codes():
    master = validate_category_master(_raw(GOOD), RULES)
    dim = build_dim_category(master, RULES, extra_codes=["HC9999999"])
    codes = set(dim["category_code"])
    assert {"-", "gas-sourcing", "HC9999999"} <= codes
    assert dim["category_code"].is_unique
    assert dim.loc[dim["category_code"] == "HC9999999", "domain"].item() == "UNMAPPED"
