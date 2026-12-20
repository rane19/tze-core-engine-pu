# src/utils/logger.py
"""
Project logging. Modules only do:

    import logging
    log = logging.getLogger(__name__)
    log.info("...")  /  log.warning("...")  /  log.error("...")

Each program start (the `if __name__ == "__main__":` block) wraps its work once:

    with log_run("epo_engine"):
        execute_daily_spend_pipeline()

What that gives:
  1. Console   : same messages as the old print(), so the .bat window looks the same.
  2. Log file  : logs/spend_core_YYYYMMDD.log, every line with time | level | run id | module.
                 A crash writes the full traceback here (the console only shows the last line).
  3. Run ledger: logs/run_history.jsonl, one JSON line per run:
                 who / which PC / git commit / start / end / OK, FAILED or STOPPED / error.
One file per day (not a rotating handler): Windows cannot rename a log file another
program still holds open, so date-named files are the safe simple choice.
"""
import getpass
import json
import logging
import socket
import sys
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timedelta
from pathlib import Path

from src.utils.safe_io import get_git_commit

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_LOG_DIR = PROJECT_ROOT / "logs"
RETENTION_DAYS = 180
FILE_FORMAT = "%(asctime)s | %(levelname)-7s | {run_id} | %(name)s | %(message)s"

log = logging.getLogger(__name__)


def _delete_old_logs(log_dir: Path, retention_days: int) -> None:
    cutoff = (datetime.now() - timedelta(days=retention_days)).strftime("%Y%m%d")
    for f in log_dir.glob("spend_core_*.log"):
        if f.stem.removeprefix("spend_core_") < cutoff:
            f.unlink(missing_ok=True)


def setup_logging(run_id: str, log_dir: Path = DEFAULT_LOG_DIR, retention_days: int = RETENTION_DAYS) -> Path:
    """Console (INFO, message only) + daily file (DEBUG, full detail). Safe to call twice."""
    log_dir.mkdir(parents=True, exist_ok=True)
    log_file = log_dir / f"spend_core_{datetime.now():%Y%m%d}.log"

    # A redirected Windows console (cp932) cannot print emoji: replace them instead of failing.
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(errors="replace")

    console = logging.StreamHandler(sys.stdout)
    console.setLevel(logging.INFO)
    console.setFormatter(logging.Formatter("%(message)s"))

    file = logging.FileHandler(log_file, encoding="utf-8")
    file.setLevel(logging.DEBUG)
    file.setFormatter(logging.Formatter(FILE_FORMAT.format(run_id=run_id), datefmt="%Y-%m-%d %H:%M:%S"))

    root = logging.getLogger()
    for old in root.handlers[:]:
        root.removeHandler(old)
        old.close()
    root.setLevel(logging.DEBUG)
    root.addHandler(console)
    root.addHandler(file)
    # Third-party libraries stay quiet unless they warn.
    for noisy in ("urllib3", "matplotlib", "fsspec", "asyncio"):
        logging.getLogger(noisy).setLevel(logging.WARNING)

    _delete_old_logs(log_dir, retention_days)
    return log_file


def _append_run_history(log_dir: Path, record: dict) -> None:
    with open(log_dir / "run_history.jsonl", "a", encoding="utf-8") as f:
        f.write(json.dumps(record, ensure_ascii=False) + "\n")


@contextmanager
def log_run(program: str, log_dir: Path = DEFAULT_LOG_DIR):
    """Wrap one program run: set up logging, record start/end/status, keep the traceback of a crash."""
    run_id = uuid.uuid4().hex[:8]
    log_file = setup_logging(run_id, log_dir)
    started = datetime.now()
    t0 = time.perf_counter()
    record = {
        "run_id": run_id,
        "program": program,
        "user": getpass.getuser(),
        "host": socket.gethostname(),
        "git_commit": get_git_commit(),
        "args": sys.argv[1:],
        "started": started.isoformat(timespec="seconds"),
    }
    log.debug(f"RUN START {program} | run_id={run_id} | commit={record['git_commit']} | args={record['args']}")
    status, error = "OK", None
    try:
        yield run_id
    except KeyboardInterrupt:
        status, error = "STOPPED", "Ctrl+C"
        log.warning("⏹️ Stopped by user (Ctrl+C).")
        raise
    except BaseException as e:
        if isinstance(e, SystemExit) and e.code in (0, None):
            raise
        status, error = "FAILED", f"{type(e).__name__}: {e}"
        log.error(f"❌ {program} FAILED: {error}")
        log.debug("Traceback:", exc_info=True)  # DEBUG = file only; Python itself prints it on the console
        log.error(f"   Full details: {log_file}  (run_id {run_id})")
        raise
    finally:
        seconds = round(time.perf_counter() - t0, 1)
        record.update(finished=datetime.now().isoformat(timespec="seconds"), seconds=seconds,
                      status=status, error=error)
        _append_run_history(log_dir, record)
        log.debug(f"RUN END {program} | status={status} | {seconds}s")
