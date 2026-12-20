# tools/rebuild_from_bronze.py
"""
Rebuild Silver + Gold from the Bronze ARCHIVE (engineer tool, rare use, not in the analyst menu).

When: the model changes in a way the daily incremental run cannot back-fill (new column read
from raw files, changed Silver logic), or production Silver is damaged.

How it stays safe:
  * Archived raw files are only READ (copied into a staging drop-zone). Nothing is moved or deleted.
  * Everything is written to <silver root>/data/_staging/<model_version>/. Production is untouched.
  * A reconciliation report compares the rebuilt Gold with production Gold before anyone decides.
  * PROMOTE is a separate, confirmed step. It first backs up the production files to
    data/_release_backup/<timestamp>/ (same layout), so rollback = promote that backup folder.

Replay rules:
  * Masters (supplier / project / category) are seeded from production Silver: they are cumulative
    unions, so the current master already contains every archived master file.
  * All archived cancellation files are ingested first; the EPO engine zero-outs cancelled lines on
    every run, so the final state matches no matter when each cancellation arrived.
  * GL and EPO archive files are replayed ONE FILE PER RUN, ordered by file name, exactly like
    daily drops (the GL duplicate tie-breaker is counted per file).

  python tools/rebuild_from_bronze.py plan
  python tools/rebuild_from_bronze.py rebuild [--force]
  python tools/rebuild_from_bronze.py rebuild --max-files 40     # pause after 40 files
  python tools/rebuild_from_bronze.py rebuild --resume           # continue (Ctrl+C once = pause too)
  python tools/rebuild_from_bronze.py promote --source <staging or backup folder>
  (add --config <yaml> to run against another environment, e.g. the demo run)
"""
import argparse
import copy
import json
import logging
import os
import shutil
import signal
import sys
from datetime import datetime
from pathlib import Path

import pandas as pd
import yaml

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.append(str(PROJECT_ROOT))

from src.utils.config_loader import ConfigHub
from src.utils.safe_io import assert_files_not_locked

log = logging.getLogger(__name__)

# engine -> (schema block with file_pattern, bronze UPDATE key, bronze ARCHIVE key)
REPLAY_ENGINES = {
    "GL": ("gl_dataset_schema", "gl_path", "gl_archive_path"),
    "EPO": ("epo_dataset_schema", "epo_path", "epo_archive_path"),
}
CANCELLATION = ("po_cancellation_dataset_schema", "po_cancellation_path", "po_cancellation_archive_path")
SEEDED_MASTERS = ["live_supplier_master", "live_project_code_master", "live_category_master"]
PROMOTED_SILVER = ["live_epo_spend_model", "live_gl_spend_model", "live_po_cancellation", "live_epo_approval_info"]
RECON_KEYS = ["Engine Type", "Year-Month", "Transaction Type"]


# ------------------------------------------------------------------
# 1. Paths
# ------------------------------------------------------------------
def _silver_root(cfg: dict) -> Path:
    return Path(cfg["update_storage_layers"]["silver"]["project_root_path"])


def _silver_file(cfg: dict, key: str) -> Path:
    meta = cfg["update_storage_layers"]["silver"]["engine_operation"][key]
    return Path(meta["folder"]) / meta["file_name"]


def _gold_file(cfg: dict, key: str) -> Path:
    meta = cfg["update_storage_layers"]["gold"]["engine_operation"][key]
    return Path(meta["folder"]) / meta["file_name"]


def assert_single_root(cfg: dict) -> None:
    """Staging, backup and promote move Silver and Gold as one folder tree under the silver root."""
    layers = cfg["update_storage_layers"]
    silver, gold = Path(layers["silver"]["project_root_path"]), Path(layers["gold"]["project_root_path"])
    if silver != gold:
        raise ValueError(f"❌ REBUILD needs silver and gold project_root_path to be the same folder "
                         f"(silver: {silver}, gold: {gold}). Separate roots are not supported by this tool yet.")


def promoted_files(cfg: dict) -> list[Path]:
    """Files a rebuild replaces, relative to the silver root (same layout in staging and backups)."""
    gold_parquet = _gold_file(cfg, "live_spend_core_model")
    return ([_silver_file(cfg, k) for k in PROMOTED_SILVER]
            + [gold_parquet, gold_parquet.with_suffix(".manifest.json"), _gold_file(cfg, "live_query_spend_core")])


def staging_root_for(cfg: dict) -> Path:
    model_version = ConfigHub.get_schema_config_gold()["model_version"]
    return _silver_root(cfg) / "data" / "_staging" / model_version


def staging_config(cfg: dict, staging_root: Path) -> dict:
    """Same config, but local Silver/Gold, vault and the 'server' all live inside staging."""
    scfg = copy.deepcopy(cfg)
    scfg["environments"]["internal_server_procure"] = str(staging_root / "_bronze_replay")
    scfg["update_storage_layers"]["silver"]["project_root_path"] = str(staging_root)
    scfg["update_storage_layers"]["gold"]["project_root_path"] = str(staging_root)
    scfg["cold_storage_layers"]["silver"]["project_root_path"] = str(staging_root / "_vault")
    return scfg


def find_archived_files(cfg: dict) -> dict[str, list[Path]]:
    schemas = ConfigHub.get_schema_config()
    server = Path(cfg["environments"]["internal_server_procure"])
    archive = cfg["archive_storage_layers"]["bronze"]
    found = {}
    for name, (schema_key, _, archive_key) in {**REPLAY_ENGINES, "CANCELLATION": CANCELLATION}.items():
        root = server / archive[archive_key]
        pattern = schemas[schema_key]["file_pattern"]
        files = [p for p in root.rglob(pattern) if p.is_file()] if root.exists() else []
        found[name] = sorted(files, key=lambda p: (p.name, str(p)))
    return found


def print_plan(archived: dict[str, list[Path]]) -> None:
    log.info("\n📋 [REBUILD PLAN] Archived Bronze files, in replay order:")
    for name, files in archived.items():
        log.info(f"  {name}: {len(files)} file(s)")
        for f in files:
            log.info(f"     - {f.name}")


# ------------------------------------------------------------------
# 2. Rebuild into staging
# ------------------------------------------------------------------
def _prepare_staging(cfg: dict, scfg: dict) -> None:
    server = Path(scfg["environments"]["internal_server_procure"])
    for key in ("gl_path", "epo_path", "po_cancellation_path", "supplier_master_path",
                "project_code_master_path", "category_master_path"):
        (server / scfg["update_storage_layers"]["bronze"][key]).mkdir(parents=True, exist_ok=True)

    for key in SEEDED_MASTERS:
        src = _silver_root(cfg) / _silver_file(cfg, key)
        if not src.exists():
            raise FileNotFoundError(f"❌ REBUILD: production master missing, cannot seed staging: {src}")
        dst = _silver_root(scfg) / _silver_file(cfg, key)
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src, dst)
        log.info(f"  ↳ [SEED] {src.name} copied from production Silver")


PROGRESS_FILE = "_rebuild_progress.json"


def _load_progress(staging_root: Path) -> list[str]:
    f = staging_root / PROGRESS_FILE
    return json.loads(f.read_text(encoding="utf-8"))["done"] if f.exists() else []


def _save_progress(staging_root: Path, done: list[str]) -> None:
    """Rewritten after every finished file (temp file + swap, so it is never half written)."""
    f = staging_root / PROGRESS_FILE
    tmp = f.with_name(f.name + ".tmp")
    tmp.write_text(json.dumps({"updated_at": datetime.now().isoformat(timespec="seconds"), "done": done},
                              indent=2), encoding="utf-8")
    os.replace(tmp, f)


class _StopAfterCurrentFile:
    """First Ctrl+C = finish the file being processed, save progress, then pause. Second Ctrl+C = stop now."""

    def __init__(self):
        self.requested = False

    def __enter__(self):
        self._previous = signal.signal(signal.SIGINT, self._handle)
        return self

    def __exit__(self, *exc):
        signal.signal(signal.SIGINT, self._previous)

    def _handle(self, signum, frame):
        if self.requested:
            raise KeyboardInterrupt
        self.requested = True
        log.info("\n⏸️  [REBUILD] Ctrl+C received: pausing after the current file (press again to stop at once).")


def run_rebuild(cfg: dict, force: bool = False, resume: bool = False, max_files: int | None = None) -> Path:
    """
    Replays archived GL/EPO files into staging. Can pause and continue:
      max_files=N  -> process N files in this session, then pause
      resume=True  -> continue an existing staging from the next unfinished file
    Gold is built and reconciled only when every file is done.
    """
    from src.engine.epo_engine.epo_runner import (
        execute_daily_spend_pipeline as run_epo_engine,
    )
    from src.engine.gl_engine.gl_runner import (
        execute_daily_spend_pipeline as run_gl_engine,
    )
    from src.spend_core_harmonizer import build_gold_layer_harmonization

    log.info("\n==================================================================")
    log.info("🏗️  [REBUILD] SILVER + GOLD FROM BRONZE ARCHIVE (STAGING ONLY)")
    log.info("==================================================================")
    staging_root = staging_root_for(cfg)
    scfg = staging_config(cfg, staging_root)
    staging_server = Path(scfg["environments"]["internal_server_procure"])
    bronze = scfg["update_storage_layers"]["bronze"]

    resuming = resume and (staging_root / PROGRESS_FILE).exists()
    if staging_root.exists() and not resuming:
        if not force:
            raise FileExistsError(f"❌ Staging already exists: {staging_root}\n"
                                  "   Continue it with --resume, or start again with --force.")
        shutil.rmtree(staging_root)

    archived = find_archived_files(cfg)
    if resuming:
        done = _load_progress(staging_root)
        log.info(f"  ↳ [RESUME] {len(done)} file(s) already done in {staging_root}")
    else:
        print_plan(archived)
        _prepare_staging(cfg, scfg)
        for f in archived["CANCELLATION"]:
            shutil.copy2(f, staging_server / bronze[CANCELLATION[1]] / f.name)
        done = []
        _save_progress(staging_root, done)

    # One flat work list, in replay order: all GL files, then all EPO files
    work = [(engine, f) for engine in REPLAY_ENGINES for f in archived[engine]]
    todo = [(engine, f) for engine, f in work if f"{engine}::{f}" not in done]
    runners = {"GL": run_gl_engine, "EPO": run_epo_engine}
    started = datetime.now()

    with ConfigHub.use_main_config(scfg), _StopAfterCurrentFile() as stop:
        for n, (engine, f) in enumerate(todo, 1):
            update_dir = staging_server / bronze[REPLAY_ENGINES[engine][1]]
            for leftover in update_dir.iterdir():          # a file left by an interrupted session
                leftover.unlink()
            log.info(f"\n🔁 [REBUILD] {len(done) + 1}/{len(work)}  {engine}: {f.name}")
            shutil.copy2(f, update_dir / f.name)
            runners[engine]()

            done.append(f"{engine}::{f}")
            _save_progress(staging_root, done)
            per_file = (datetime.now() - started) / n
            log.info(f"  ⏱️  {len(done)}/{len(work)} done, ~{per_file * (len(work) - len(done))} left at this pace")

            if len(done) < len(work) and (stop.requested or (max_files and n >= max_files)):
                log.info(f"\n⏸️  [REBUILD] Paused after {len(done)}/{len(work)} files. Staging is kept.\n"
                      "   Continue later with:  python tools/rebuild_from_bronze.py rebuild --resume")
                return staging_root

        build_gold_layer_harmonization()

    report, summary = reconcile(_silver_root(cfg) / _gold_file(cfg, "live_spend_core_model"),
                                staging_root / _gold_file(cfg, "live_spend_core_model"))
    report.to_csv(staging_root / "reconciliation_report.csv", index=False, encoding="utf-8-sig")
    print_reconciliation(summary, staging_root)
    return staging_root


# ------------------------------------------------------------------
# 3. Reconciliation (production Gold vs rebuilt Gold)
# ------------------------------------------------------------------
def _totals(gold: pd.DataFrame) -> pd.DataFrame:
    df = gold[RECON_KEYS].astype(str).copy()
    for col in ("PO Amount", "AP Amount"):
        df[col] = pd.to_numeric(gold[col], errors="coerce").fillna(0.0)
    return df.groupby(RECON_KEYS, dropna=False).agg(
        rows=("PO Amount", "size"), po_amount=("PO Amount", "sum"), ap_amount=("AP Amount", "sum")).reset_index()


def reconcile(production_gold: Path, rebuilt_gold: Path) -> tuple[pd.DataFrame, dict]:
    rebuilt = pd.read_parquet(rebuilt_gold)
    production = pd.read_parquet(production_gold) if Path(production_gold).exists() else rebuilt.iloc[0:0]

    report = _totals(production).merge(_totals(rebuilt), on=RECON_KEYS, how="outer",
                                       suffixes=("_production", "_rebuild")).fillna(0)
    for m in ("rows", "po_amount", "ap_amount"):
        report[f"{m}_diff"] = (report[f"{m}_rebuild"] - report[f"{m}_production"]).round(2)
    report["status"] = report[["rows_diff", "po_amount_diff", "ap_amount_diff"]].abs().sum(axis=1).map(
        lambda d: "MATCH" if d == 0 else "DIFF")
    report = report.sort_values(RECON_KEYS).reset_index(drop=True)

    prod_ids, new_ids = set(production["Spend Model ID"]), set(rebuilt["Spend Model ID"])
    summary = {
        "rows_production": len(production), "rows_rebuild": len(rebuilt),
        "po_amount_production": round(float(pd.to_numeric(production["PO Amount"]).sum()), 2),
        "po_amount_rebuild": round(float(pd.to_numeric(rebuilt["PO Amount"]).sum()), 2),
        "ap_amount_production": round(float(pd.to_numeric(production["AP Amount"]).sum()), 2),
        "ap_amount_rebuild": round(float(pd.to_numeric(rebuilt["AP Amount"]).sum()), 2),
        "groups_with_diff": int((report["status"] == "DIFF").sum()),
        "ids_only_in_production": sorted(prod_ids - new_ids),
        "ids_only_in_rebuild": sorted(new_ids - prod_ids),
    }
    summary["match"] = (summary["groups_with_diff"] == 0 and not summary["ids_only_in_production"]
                        and not summary["ids_only_in_rebuild"])
    return report, summary


def print_reconciliation(summary: dict, staging_root: Path) -> None:
    log.info("\n📊 [RECONCILIATION] Production Gold vs rebuilt Gold")
    for k in ("rows", "po_amount", "ap_amount"):
        log.info(f"  {k:<10} production {summary[f'{k}_production']:>18,}   rebuild {summary[f'{k}_rebuild']:>18,}")
    log.info(f"  Year-Month x Transaction Type groups with a difference: {summary['groups_with_diff']}")
    log.info(f"  Spend Model IDs only in production: {len(summary['ids_only_in_production'])}, "
          f"only in rebuild: {len(summary['ids_only_in_rebuild'])}")
    verdict = "✅ MATCH" if summary["match"] else "⚠️ DIFFERENCES: read reconciliation_report.csv before promoting"
    log.info(f"  {verdict}\n  Report: {staging_root / 'reconciliation_report.csv'}")
    log.info(f"  Next: python tools/rebuild_from_bronze.py promote --source \"{staging_root}\"")


# ------------------------------------------------------------------
# 4. Promote (and rollback = promote a backup folder)
# ------------------------------------------------------------------
def _copy_atomic(src: Path, dst: Path) -> None:
    dst.parent.mkdir(parents=True, exist_ok=True)
    tmp = dst.with_name(dst.name + ".tmp")
    shutil.copy2(src, tmp)
    os.replace(tmp, dst)


def _new_backup_dir(parent: Path) -> Path:
    """Fresh folder per promote, so a rollback never writes into the backup it is restoring from."""
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    candidate, n = parent / stamp, 1
    while candidate.exists():
        n += 1
        candidate = parent / f"{stamp}_{n}"
    return candidate


def promote(cfg: dict, source_root: Path, confirm: bool = True) -> Path:
    source_root = Path(source_root)
    silver_root = _silver_root(cfg)
    files = [f for f in promoted_files(cfg) if (source_root / f).exists()]
    missing = [str(f) for f in promoted_files(cfg) if not (source_root / f).exists()]
    if not files:
        raise FileNotFoundError(f"❌ PROMOTE: nothing to promote in {source_root}")
    log.info(f"\n🚀 [PROMOTE] {source_root}  ➡️  {silver_root}")
    for f in files:
        log.info(f"  - {f}")
    if missing:
        log.info(f"  (not in source, left as is: {missing})")
    if confirm and input("Type PROMOTE to replace the production files: ").strip() != "PROMOTE":
        log.info("  ↳ Cancelled. Nothing changed.")
        return source_root

    assert_files_not_locked([silver_root / f for f in files])
    backup_root = _new_backup_dir(silver_root / "data" / "_release_backup")
    for f in files:
        if (silver_root / f).exists():
            _copy_atomic(silver_root / f, backup_root / f)
    log.info(f"  ↳ [BACKUP] Production files saved to: {backup_root}")

    for f in files:
        _copy_atomic(source_root / f, silver_root / f)

    # Keep the network vault in step for the two Silver models
    vault_root = Path(cfg["cold_storage_layers"]["silver"]["project_root_path"])
    vault_db = cfg["cold_storage_layers"]["silver"]["database"]
    for key, vault_key in (("live_epo_spend_model", "epo_spend_model_vault"),
                           ("live_gl_spend_model", "gl_spend_model_core_vault")):
        src = silver_root / _silver_file(cfg, key)
        try:
            _copy_atomic(src, vault_root / vault_db[vault_key] / src.name)
        except OSError as e:
            log.warning(f"  ⚠️ [WARN] Vault copy failed for {src.name}: {e}")

    log.info("✨ [SUCCESS] Promoted. Run menu [7] to refresh the Power BI export.")
    log.info(f"  Rollback: python tools/rebuild_from_bronze.py promote --source \"{backup_root}\"")
    return backup_root


# ------------------------------------------------------------------
# 5. CLI
# ------------------------------------------------------------------
def main() -> None:
    parser = argparse.ArgumentParser(description="Rebuild Silver + Gold from the Bronze archive.")
    parser.add_argument("command", choices=["plan", "rebuild", "promote"])
    parser.add_argument("--config", type=Path, help="alternative main config yaml (e.g. demo run)")
    parser.add_argument("--source", type=Path, help="promote: staging or _release_backup folder")
    parser.add_argument("--force", action="store_true", help="rebuild: replace an existing staging folder")
    parser.add_argument("--resume", action="store_true", help="rebuild: continue a paused staging")
    parser.add_argument("--max-files", type=int, help="rebuild: process at most N files this session, then pause")
    args = parser.parse_args()

    if args.config:
        cfg = yaml.safe_load(args.config.read_text(encoding="utf-8"))
    else:
        cfg = ConfigHub.get_main_config()
    assert_single_root(cfg)

    with ConfigHub.use_main_config(cfg):
        if args.command == "plan":
            print_plan(find_archived_files(cfg))
        elif args.command == "rebuild":
            run_rebuild(cfg, force=args.force, resume=args.resume, max_files=args.max_files)
        else:
            if not args.source:
                parser.error("promote needs --source")
            promote(cfg, args.source)


if __name__ == "__main__":
    from src.utils.logger import log_run

    with log_run("rebuild_from_bronze"):
        main()
