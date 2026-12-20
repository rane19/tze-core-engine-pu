"""
End-to-end Gold build on synthetic Silver data in a temp folder (no network paths, no real data).
"""
import copy
import json
from pathlib import Path

import duckdb
import pandas as pd
import pytest

from src import spend_core_harmonizer as harmonizer
from src.utils.config_loader import ConfigHub

REAL_MAIN = ConfigHub.get_main_config()
GOLD = ConfigHub.get_schema_config_gold()["gold_harmonizer_schema"]


def _silver_frame(mapping: dict, rows: list[dict]) -> pd.DataFrame:
    gold_to_silver = {v: k for k, v in mapping.items()}
    data = {silver: [r.get(gold, "") for r in rows] for gold, silver in gold_to_silver.items()}
    return pd.DataFrame(data)


@pytest.fixture
def sandbox(tmp_path, monkeypatch):
    cfg = copy.deepcopy(REAL_MAIN)
    cfg["environments"]["internal_server_procure"] = str(tmp_path / "server")
    cfg["update_storage_layers"]["silver"]["project_root_path"] = str(tmp_path / "local")
    cfg["update_storage_layers"]["gold"]["project_root_path"] = str(tmp_path / "gold")   # separate on purpose: proves gold uses its own root
    cfg["cold_storage_layers"]["silver"]["project_root_path"] = str(tmp_path / "vault")
    monkeypatch.setattr(ConfigHub, "get_main_config", classmethod(lambda cls: cfg))

    silver_root = Path(cfg["update_storage_layers"]["silver"]["project_root_path"])
    ops = cfg["update_storage_layers"]["silver"]["engine_operation"]

    def path_of(key):
        meta = ops[key]
        p = silver_root / meta["folder"] / meta["file_name"]
        p.parent.mkdir(parents=True, exist_ok=True)
        return p

    base = {"Year": "2026", "Month": "11", "Year-Month": "2026-11", "PO/AP Date": "2026-11-05",
            "OPEX/CAPEX": "OPEX", "Account Code": "A100", "PO Amount": 100.0, "AP Amount": 100.0}
    epo = _silver_frame(GOLD["epo_to_gold_mapping"], [
        {**base, "INT/EXT": "EXT", "Transaction Type": "PRPO", "Material Code": "HC0101000", "Spend Model ID": "PO1_1"},
        {**base, "INT/EXT": "EXT", "Transaction Type": "GASNET", "Material Code": "", "Spend Model ID": "PO2_1"},
        {**base, "INT/EXT": "INT", "Transaction Type": "PRPO", "Material Code": "HC9999999", "Spend Model ID": "PO3_1"},
    ])
    epo["pr_approver"] = ["approver_a", "approver_b", "approver_c"]
    epo["requestor"] = ["requestor_a", "requestor_b", "requestor_c"]
    epo.to_parquet(path_of("live_epo_spend_model"))

    gl = _silver_frame(GOLD["gl_to_gold_mapping"], [
        {**base, "INT/EXT": "EXT", "Transaction Type": "FB", "Material Code": "J0001", "Spend Model ID": "AP1",
         "Account Code": "J00835010"},
    ])
    gl.to_parquet(path_of("live_gl_spend_model"))
    pd.DataFrame({"supplier": ["S1"]}).to_parquet(path_of("live_supplier_master"))
    pd.DataFrame({"project_code": ["P1"]}).to_parquet(path_of("live_project_code_master"))

    # Category master dropped by operations into the bronze drop-zone
    drop = Path(cfg["environments"]["internal_server_procure"]) / cfg["update_storage_layers"]["bronze"]["category_master_path"]
    drop.mkdir(parents=True, exist_ok=True)
    (drop / "category_master.csv").write_text(
        "ultimate_master_material_code,domain,category_family,sub_family,item_description,source_system,spend_type\n"
        "HC0101000,A - ENERGY,F 0100 - Electricity,0101 - Electricity,Electricity,Orion,DIRECT\n"
        "AC93009301,B - GAS PRODUCTS,B9300 - Air Gases,AC93009301 - LOX,LOX,Vega,DIRECT\n",
        encoding="utf-8",
    )
    return cfg, silver_root, drop


def test_gold_build_end_to_end(sandbox):
    cfg, _, drop = sandbox
    harmonizer.build_gold_layer_harmonization()

    gold_root = Path(cfg["update_storage_layers"]["gold"]["project_root_path"])
    gold_ops = cfg["update_storage_layers"]["gold"]["engine_operation"]
    gold_file = gold_root / gold_ops["live_spend_core_model"]["folder"] / gold_ops["live_spend_core_model"]["file_name"]
    db_file = gold_root / gold_ops["live_query_spend_core"]["folder"] / gold_ops["live_query_spend_core"]["file_name"]

    gold_raw = pd.read_parquet(gold_file)
    assert list(gold_raw.columns) == GOLD["final_columns"]
    gold = gold_raw.set_index("Spend Model ID")
    assert gold.loc["PO1_1", "Category Code"] == "HC0101000"
    assert gold.loc["PO2_1", "Category Code"] == "gas-sourcing"
    assert gold.loc["AP1", "Material Code"] == "J0001"
    assert gold.loc["AP1", "Category Code"] == "-"
    assert not {"Is Spend", "Is Regular Spend"} & set(gold.columns)   # spend filters live in Power BI, not Gold
    # Personal data must never reach Gold / Power BI
    assert not {"pr_approver", "requestor"} & set(gold.columns)

    manifest = json.loads(gold_file.with_suffix(".manifest.json").read_text(encoding="utf-8"))
    assert manifest["model_version"] == "0.2.0" and manifest["row_count"] == 4

    # Category csv consumed and archived
    assert not list(drop.glob("*.csv"))

    # Gold DuckDB holds only the spend core table; analysts build their own views
    with duckdb.connect(str(db_file), read_only=True) as con:
        tables = {r[0] for r in con.execute("SELECT table_name FROM information_schema.tables").fetchall()}
        assert tables == {"spend_core_db"}
        assert con.execute("SELECT count(*) FROM spend_core_db").fetchone()[0] == 4

    # Second build: previous Gold is snapshotted for audit
    harmonizer.build_gold_layer_harmonization()
    archive = gold_root / cfg["update_storage_layers"]["gold"]["gold_archive"]["folder"] / "0.2.0"
    snaps = [p for p in archive.iterdir() if p.is_dir()]
    assert len(snaps) == 1 and (snaps[0] / gold_file.name).exists()
