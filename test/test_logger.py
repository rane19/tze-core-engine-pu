# test/test_logger.py
"""log_run: log file gets every line with run id, a crash keeps its traceback, run_history.jsonl records each run."""
import json
import logging

import pytest

from src.utils.logger import log_run

log = logging.getLogger("spend_test")


@pytest.fixture(autouse=True)
def _restore_root_logger():
    root = logging.getLogger()
    saved, level = root.handlers[:], root.level
    yield
    for h in root.handlers[:]:
        root.removeHandler(h)
        h.close()
    root.handlers[:] = saved
    root.setLevel(level)


def _history(log_dir):
    return [json.loads(line) for line in (log_dir / "run_history.jsonl").read_text(encoding="utf-8").splitlines()]


def test_ok_run_writes_log_file_and_history(tmp_path):
    with log_run("unit_ok", log_dir=tmp_path) as run_id:
        log.info("✨ hello 日本語")
        log.warning("⚠️ careful")

    text = next(tmp_path.glob("spend_core_*.log")).read_text(encoding="utf-8")
    assert f"| INFO    | {run_id} | spend_test | ✨ hello 日本語" in text
    assert f"| WARNING | {run_id} | spend_test | ⚠️ careful" in text
    (rec,) = _history(tmp_path)
    assert rec["program"] == "unit_ok" and rec["status"] == "OK" and rec["error"] is None
    assert rec["run_id"] == run_id and rec["user"] and rec["host"]


def test_failed_run_keeps_traceback_and_reraises(tmp_path):
    def stage_that_breaks():
        raise ValueError("Pipeline stopped: Column 'int_ext' contains invalid null (NA) values.")

    with pytest.raises(ValueError), log_run("unit_fail", log_dir=tmp_path):
        stage_that_breaks()

    text = next(tmp_path.glob("spend_core_*.log")).read_text(encoding="utf-8")
    assert "Traceback (most recent call last)" in text
    assert "stage_that_breaks" in text  # the function where it broke is in the file
    (rec,) = _history(tmp_path)
    assert rec["status"] == "FAILED" and rec["error"].startswith("ValueError: Pipeline stopped")


def test_ctrl_c_is_recorded_as_stopped(tmp_path):
    with pytest.raises(KeyboardInterrupt), log_run("unit_stop", log_dir=tmp_path):
        raise KeyboardInterrupt
    assert _history(tmp_path)[0]["status"] == "STOPPED"


def test_two_runs_same_day_append_to_one_file(tmp_path):
    with log_run("first", log_dir=tmp_path):
        log.info("run one")
    with log_run("second", log_dir=tmp_path):
        log.info("run two")
    files = list(tmp_path.glob("spend_core_*.log"))
    assert len(files) == 1
    text = files[0].read_text(encoding="utf-8")
    assert "run one" in text and "run two" in text
    assert [r["program"] for r in _history(tmp_path)] == ["first", "second"]
