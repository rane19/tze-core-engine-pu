@echo off
title Spend Core - Official DuckDB CLI
color 0A

echo ======================================================
echo    INITIALIZING DUCKDB OFFICIAL SQL ENVIRONMENT...
echo ======================================================
echo.

:: 1. Go to the project folder (this .bat's own folder, where src\duckdb.exe lives) - works on any PC
cd /d "%~dp0"

:: 2. Safety Gate
if not exist "src\duckdb.exe" (
    echo [ERROR] duckdb.exe was not found in your 'src' folder!
    pause
    exit /b
)

:: 3. Launch CLI and point it to the CORRECT DATA folder's absolute path
src\duckdb.exe "C:\Users\analyst\Documents\GeneralData\spend_core_engine_project\data\query_operation\spend_core_model.duckdb"