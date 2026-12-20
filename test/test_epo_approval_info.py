import pandas as pd

from src.engine.epo_engine.epo_runner import save_epo_approval_info


def test_approval_info_keeps_only_key_and_people_columns(tmp_path):
    epo = pd.DataFrame({
        "epo_unique_id": ["PO1_1", "PO1_2", "PO1_2"],
        "po_number": ["PO1", "PO1", "PO1"],
        "final_po_amount": [100.0, 200.0, 200.0],
        "pr_approver": ["approver_a", "approver_b", "approver_c"],
        "requestor": ["requestor_a", "requestor_b", "requestor_c"],
    })
    target = tmp_path / "data" / "epo_operation" / "epo_approval_info.parquet"
    save_epo_approval_info(epo, target)

    out = pd.read_parquet(target)
    assert list(out.columns) == ["epo_unique_id", "pr_approver", "requestor"]
    assert out["epo_unique_id"].tolist() == ["PO1_1", "PO1_2"]        # one row per PO line
    assert out.loc[1, "pr_approver"] == "approver_c"                  # latest wins
