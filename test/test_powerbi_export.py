"""Power BI star-schema export on synthetic Gold data (no real data, temp folders only)."""
import copy
import json
from pathlib import Path

import pandas as pd
import pytest

from distribution_hub import powerbi_export as bi
from src.utils.config_loader import ConfigHub

GOLD_COLS = ConfigHub.get_schema_config_gold()["gold_harmonizer_schema"]["final_columns"]
SORT_ORDERS = ConfigHub.get_schema_config_gold()["gold_harmonizer_schema"]["sort_orders"]
CAT_RULES = ConfigHub.get_schema_config()["category_master_schema"]


def _gold() -> pd.DataFrame:
    base = {c: "" for c in GOLD_COLS}
    base.update({"INT/EXT": "EXT", "Transaction Type": "PRPO", "OPEX/CAPEX": "OPEX", "Engine Type": "EPO",
                 "Payment Term": "30D", "Org Name": "ORG1", "Category Code": "-"})
    rows = [
        # Same supplier code, renamed over time -> latest name wins
        {"Year": "2026", "Month": "Oct", "Year-Month": "2026-10", "PO/AP Date": "2026-10-01",
         "Supplier Code": "S1", "Supplier": "Old Name", "PO Amount": 100.0, "AP Amount": 90.0,
         "Category Code": "HC0101000", "Project Code": "P1", "Project Code Desc": "Project one"},
        {"Year": "2026", "Month": "Nov", "Year-Month": "2026-11", "PO/AP Date": "2026-11-05",
         "Supplier Code": " S1 ", "Supplier": "New Name", "PO Amount": 50.0, "AP Amount": 0.0,
         "Transaction Type": "GASNET", "Category Code": "gas-sourcing"},
        # Blank supplier code / blank project -> "-" ; code not in master -> UNMAPPED
        {"Year": "2026", "Month": "Nov", "Year-Month": "2026-11", "PO/AP Date": "2026-11-06",
         "Supplier Code": None, "Supplier": "", "PO Amount": 10.0, "AP Amount": 10.0,
         "INT/EXT": "INT", "Engine Type": "GL", "Category Code": "HC9999999"},
    ]
    return pd.DataFrame([{**base, **r} for r in rows])[GOLD_COLS]


def _master() -> pd.DataFrame:
    return pd.DataFrame([{"category_code": "HC0101000", "domain": "A - ENERGY", "category_family": "F",
                          "sub_family": "S", "item_description": "Electricity", "source_system": "Orion",
                          "spend_type": "DIRECT"}])


def test_star_schema_tables_and_relationships():
    gold = _gold()
    tables = bi.build_star_schema(gold, _master(), CAT_RULES, SORT_ORDERS)
    bi.validate_star_schema(tables, gold)   # row count, totals, unique keys, no orphans

    fact = tables["fact_spend"]
    assert not set(bi.MOVED_TO_DIMS) & set(fact.columns)
    assert fact["Supplier Code"].tolist() == ["S1", "S1", "-"]
    assert str(fact["PO/AP Date"].dtype).startswith("datetime64")

    sup = tables["dim_supplier"].set_index("Supplier Code")["Supplier"]
    assert sup.to_dict() == {"-": "-", "S1": "New Name"}

    assert tables["dim_project"].set_index("Project Code")["Project Code Desc"].to_dict() == {
        "-": "-", "P1": "Project one"}

    tx = tables["dim_transaction_type"]
    assert tx["Transaction Type"].tolist() == ["PRPO", "GASNET"]
    assert tx["Sort Order"].tolist() == [1, 7]

    period = tables["dim_period"]
    assert period[["Year-Month", "Year", "Month", "Month Name", "Month-Year", "Period Sort"]].values.tolist() == [
        ["2026-10", 2026, 10, "Oct", "Oct-26", 202610],
        ["2026-11", 2026, 11, "Nov", "Nov-26", 202611],
    ]

    cat = tables["dim_category"].set_index("Category Code")
    assert cat.loc["HC0101000", "Domain"] == "A - ENERGY"
    assert cat.loc["HC9999999", "Domain"] == "UNMAPPED"
    assert {"-", "gas-sourcing"} <= set(cat.index)


def test_validation_stops_on_orphan_key():
    gold = _gold()
    tables = bi.build_star_schema(gold, _master(), CAT_RULES, SORT_ORDERS)
    tables["dim_supplier"] = tables["dim_supplier"].iloc[:1]
    with pytest.raises(ValueError, match="missing from dim_supplier"):
        bi.validate_star_schema(tables, gold)


@pytest.fixture
def bi_sandbox(tmp_path, monkeypatch):
    cfg = copy.deepcopy(ConfigHub.get_main_config())
    cfg["update_storage_layers"]["silver"]["project_root_path"] = str(tmp_path / "local")
    cfg["update_storage_layers"]["gold"]["project_root_path"] = str(tmp_path / "gold")
    bi_cfg = cfg["distribution_layers"]["powerbi"]["spend_core_engine"]
    bi_cfg["local_root_path"] = str(tmp_path / "BI_DATA")
    bi_cfg["vault_root_path"] = str(tmp_path / "server")
    bi_cfg["backup_retention_count"] = 2
    monkeypatch.setattr(ConfigHub, "get_main_config", classmethod(lambda cls: cfg))

    ops = cfg["update_storage_layers"]
    gold_meta = ops["gold"]["engine_operation"]["live_spend_core_model"]
    cat_meta = ops["silver"]["engine_operation"]["live_category_master"]
    for df, layer, meta in ((_gold(), "gold", gold_meta), (_master(), "silver", cat_meta)):
        p = Path(ops[layer]["project_root_path"]) / meta["folder"] / meta["file_name"]
        p.parent.mkdir(parents=True, exist_ok=True)
        df.to_parquet(p)
    return bi_cfg


def test_export_writes_active_backup_and_vault(bi_sandbox):
    bi.run_powerbi_export()
    active = Path(bi_sandbox["local_root_path"]) / bi_sandbox["active_folder"]
    vault = Path(bi_sandbox["vault_root_path"]) / bi_sandbox["vault_folder"]

    assert (active / "fact_spend.parquet").exists() and (active / "dim_period.parquet").exists()
    assert (vault / "fact_spend.parquet").exists()
    manifest = json.loads((active / bi.MANIFEST_NAME).read_text(encoding="utf-8"))
    assert manifest["row_counts"]["fact_spend"] == 3
    assert manifest["amount_totals"] == {"PO Amount": 160.0, "AP Amount": 100.0}

    # Re-runs back up the previous export; only the newest 2 backups are kept
    for _ in range(3):
        bi.run_powerbi_export()
    backups = Path(bi_sandbox["local_root_path"]) / bi_sandbox["backup_folder"]
    snaps = [p for p in backups.iterdir() if p.is_dir()]
    assert 1 <= len(snaps) <= 2
    assert (snaps[0] / "fact_spend.parquet").exists()
