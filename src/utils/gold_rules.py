# src/utils/gold_rules.py
"""
Material Code -> Category Code rules for the Gold layer.
Values (code pattern, "gas-sourcing", "-") come from category_code_rules in schema_config_gold.yaml.
"""
import pandas as pd


def _clean_code(series: pd.Series) -> pd.Series:
    return series.astype("string").str.strip().str.upper()


def _is_category_code(code: pd.Series, rules: dict) -> pd.Series:
    return code.str.match(rules["code_regex"]).fillna(False).astype(bool)


def normalize_material_code(series: pd.Series) -> pd.Series:
    """Raw code kept as-is, only trimmed; empty strings become NULL (NULL is allowed in Gold)."""
    s = series.astype("string").str.strip()
    return s.mask(s == "", pd.NA)


def derive_category_code(df: pd.DataFrame, rules: dict) -> pd.DataFrame:
    """HC/AC code -> keep it; else GASNET -> "gas-sourcing"; else "-"."""
    code = _clean_code(df["Material Code"])
    is_code = _is_category_code(code, rules)
    is_gasnet = df["Transaction Type"].astype(str).str.strip() == "GASNET"

    result = pd.Series(rules["default_value"], index=df.index, dtype="object")
    result[is_gasnet] = rules["gasnet_value"]
    result[is_code] = code[is_code]

    df = df.copy()
    df["Category Code"] = result.astype(str)
    return df


def report_malformed_codes(df: pd.DataFrame, rules: dict) -> pd.Series:
    """Codes that start with HC/AC but do not match the code pattern (they fall back to '-')."""
    code = _clean_code(df["Material Code"])
    looks_like_code = code.str.match(r"^(HC|AC)").fillna(False).astype(bool)
    return code[looks_like_code & ~_is_category_code(code, rules)].value_counts()


def validate_category_code(df: pd.DataFrame, rules: dict) -> None:
    """Safeguard: only an HC/AC code, "gas-sourcing" or "-" may leave the Gold layer (no NULL)."""
    col = df["Category Code"]
    ok = _is_category_code(col.astype("string"), rules) | col.isin([rules["gasnet_value"], rules["default_value"]])
    bad = ~ok
    if bad.any():
        sample = col[bad].astype(str).value_counts().head(10).to_dict()
        raise ValueError(
            f"\n❌ CRITICAL GOLD FAILURE: 'Category Code' has {int(bad.sum())} NULL/invalid values.\n"
            f"Samples: {sample}"
        )


def find_unmapped_codes(df: pd.DataFrame, rules: dict, master_codes: set) -> pd.Series:
    """HC/AC Category Codes present in spend data but missing from the category master."""
    code = df["Category Code"].astype(str)
    return code[_is_category_code(code.astype("string"), rules) & ~code.isin(master_codes)].value_counts()
