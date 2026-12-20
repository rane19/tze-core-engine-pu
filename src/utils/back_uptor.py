import logging
from datetime import datetime
from pathlib import Path

import pandas as pd

log = logging.getLogger(__name__)


# Convert back up as a utility function
# hardcored as save back up to parquet
def back_up_to_parquet(df: pd.DataFrame, full_file_destination: Path):
    if not full_file_destination.is_absolute():
        raise ValueError(f"Path must be a full path: {full_file_destination}")
    
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    backup_dir = full_file_destination.parent / "backup"
    backup_dir.mkdir(parents=True, exist_ok=True)
    backup_path = backup_dir / f"{full_file_destination.stem}_bak_{timestamp}{full_file_destination.suffix}"

    df.to_parquet(backup_path)
    log.info(f"    ↳ Saved structural backup snapshot to: {backup_path}")