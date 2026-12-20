# src/utils/validators.py
import logging
import os
from pathlib import Path

log = logging.getLogger(__name__)


# Get all file names in folder and Check no files - specific pattern
def get_engine_source_files(folder_path: Path, pattern: str, allow_empty: bool = False) -> list[Path]:
    # check path
    if not folder_path.exists():
        raise FileNotFoundError(f"❌ Target directory does not exist: {folder_path}")
    
    engine_required_files_ls = [f for f in folder_path.glob(pattern) if f.is_file()]
    # if no required files found clause
    if not engine_required_files_ls:
        if allow_empty:
            return [] # Return a clean, empty list instead of crashing!
        else:
             raise FileNotFoundError(f"⚠️ Warning: No files matching pattern '{pattern}' found in {folder_path}")
    return engine_required_files_ls

# Check empty content 0 size file
def check_files_not_empty(file_path: Path) :
    if os.path.getsize(file_path) == 0:
        raise ValueError(f"❌ CRITICAL STOP: File is empty (0 bytes): {file_path.name}")

# Unicode Checker
def get_csv_encoding(file_path: Path) -> str:
    """
    Safely identifies the correct encoding for Japanese CSV files.
    Tests standard UTF-8 first, then falls back to Windows CP932 (Shift-JIS).
    """
    # The order of operations for Japanese corporate data
    encodings_to_try = ['utf-8', 'cp932', 'shift_jis', 'utf-8-sig']
    
    for enc in encodings_to_try:
        try:
            # Try reading the first 2000 characters to validate the encoding
            with open(file_path, 'r', encoding=enc) as f:
                f.read(2000)
            return enc  # If it doesn't throw an error, we found the exact match!
            
        except UnicodeDecodeError:
            # If it fails, silently catch the error and try the next encoding
            continue
            
    # Default fallback if everything somehow fails
    log.warning(f"  ↳ [WARNING] Could not definitively lock encoding for {file_path.name}. Defaulting to utf-8.")
    return 'utf-8'

# filesPaths_with_encoding_checked = [(f, UnicodeChecker(f)) for f in FL_PATH]
# df = pd.concat(pd.read_csv(f ,engine="python", encoding=enc) for f , enc, in filesPaths_with_encoding_checked)

def process_and_validate_file_pool(file_list: list[Path]) -> list[tuple[Path, str]]:
    """
    The Gatekeeper: Runs every file through the verification sequence.
    Returns a list of validated (file_path, encoding) tuples.
    """
    validated_pool = []
    for file_path in file_list:
        # Checkpoint 1: Verify file content exists
        check_files_not_empty(file_path)
        
        # Checkpoint 2: Identify structural encoding character format
        encoding_profile = get_csv_encoding(file_path)
            
        validated_pool.append((file_path, encoding_profile))
        
    return validated_pool    