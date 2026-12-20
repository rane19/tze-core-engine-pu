# src/utils/safe_io.py
"""
Crash-safe file writes and Gold audit snapshots.

Why: writing a parquet straight over the live file means a crash mid-write leaves a
corrupted live model. Writing to a temp file and swapping with os.replace is atomic:
readers see either the old file or the new one, never half of one.
"""
import json
import logging
import os
import shutil
import subprocess
from datetime import datetime
from pathlib import Path

import pandas as pd

log = logging.getLogger(__name__)

PROJECT_ROOT = Path(__file__).resolve().parents[2]


def atomic_write_parquet(df: pd.DataFrame, target: Path) -> None:
    target = Path(target)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_name(target.name + ".tmp")
    df.to_parquet(tmp)
    os.replace(tmp, target)


def assert_files_not_locked(files: list[Path], hint: str = "close Power BI / DuckDB and retry") -> None:
    """Windows keeps files locked while Power BI or a DuckDB connection has them open: fail before writing."""
    locked = []
    for f in files:
        if Path(f).exists():
            try:
                with open(f, "r+b"):
                    pass
            except PermissionError:
                locked.append(Path(f).name)
    if locked:
        raise PermissionError(f"❌ Files are open in another program ({hint}): {locked}")


def get_git_commit() -> str:
    """Commit hash of the code that produced a file (for audit). 'unknown' if git is absent."""
    try:
        out = subprocess.run(
            ["git", "rev-parse", "--short", "HEAD"],
            cwd=PROJECT_ROOT, capture_output=True, text=True, timeout=10, check=False,
        )
        return out.stdout.strip() or "unknown"
    except (OSError, subprocess.SubprocessError):
        return "unknown"


def build_gold_manifest(gold_df: pd.DataFrame, model_version: str) -> dict:
    """Row counts and amount totals so two Gold builds can be reconciled without opening them."""
    amounts = {
        col: round(float(pd.to_numeric(gold_df[col], errors="coerce").sum()), 2)
        for col in ("PO Amount", "AP Amount") if col in gold_df.columns
    }
    by_engine = (
        gold_df["Engine Type"].value_counts().to_dict() if "Engine Type" in gold_df.columns else {}
    )
    return {
        "model_version": model_version,
        "git_commit": get_git_commit(),
        "built_at": datetime.now().isoformat(timespec="seconds"),
        "row_count": len(gold_df),
        "rows_by_engine": {str(k): int(v) for k, v in by_engine.items()},
        "amount_totals": amounts,
        "columns": list(gold_df.columns),
    }


def write_manifest(manifest: dict, target: Path) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_name(target.name + ".tmp")
    tmp.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp, target)


def snapshot_gold_before_rebuild(
    gold_files: list[Path], archive_root: Path, retention_count: int
) -> Path | None:
    """
    Copies the current Gold files (parquet, duckdb, manifest) into
    <archive_root>/<model_version>/<timestamp>/ before they are overwritten.
    The model version is read from the existing manifest ("pre-0.2.0" if none exists).
    """
    existing = [Path(f) for f in gold_files if Path(f).exists()]
    if not existing:
        log.info("  ↳ [ARCHIVE] No previous Gold build found. Nothing to snapshot.")
        return None

    old_version = "pre-0.2.0"
    for f in existing:
        if f.suffix == ".json":
            try:
                old_version = json.loads(f.read_text(encoding="utf-8")).get("model_version", old_version)
            except (OSError, ValueError):
                pass

    version_dir = Path(archive_root) / old_version
    snap_dir = version_dir / datetime.now().strftime("%Y%m%d_%H%M%S")
    snap_dir.mkdir(parents=True, exist_ok=True)
    for f in existing:
        shutil.copy2(f, snap_dir / f.name)
    log.info(f"  ↳ [ARCHIVE] Previous Gold build ({old_version}) snapshotted to: {snap_dir}")

    # Retention: keep the newest N snapshots of this model version
    snapshots = sorted(p for p in version_dir.iterdir() if p.is_dir())
    for old in snapshots[:-retention_count] if retention_count > 0 else []:
        shutil.rmtree(old, ignore_errors=True)
        log.info(f"  ↳ [RETENTION] Removed old Gold snapshot: {old.name}")
    return snap_dir
