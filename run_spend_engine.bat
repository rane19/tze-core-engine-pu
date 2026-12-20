@echo off
title Spend Core Data Engine - Control Panel
color 0A

:: Set the path to your specific virtual environment Python executable
set PYTHON_EXE=".venv\Scripts\python.exe"

:MAIN_MENU
cls
echo ==================================================================
echo              SPEND CORE DATA ENGINE - CONTROL PANEL
echo ==================================================================
echo.
echo Please select the process you want to run:
echo.
echo   [1] Run FULL Daily Pipeline (Smart Auto-Detect + Harmonize)
echo   [2] Run GL Engine ONLY (Standalone)
echo   [3] Run EPO Engine ONLY (Standalone)
echo   [4] Rebuild Gold ONLY (Silver to Gold + DuckDB, no raw data needed; picks up a new Category Master drop)
echo   [5] Update Project Master Mapping Only
echo   [6] Update Supplier Master Mapping Only
echo   [7] Export Power BI Star Schema (close Power BI first)
echo   [8] Exit
echo.
echo ==================================================================
set /p choice="Type a number (1-8) and press ENTER: "

if "%choice%"=="1" goto RUN_FULL_PIPELINE
if "%choice%"=="2" goto RUN_GL_ONLY
if "%choice%"=="3" goto RUN_EPO_ONLY
if "%choice%"=="4" goto RUN_HARMONIZER_ONLY
if "%choice%"=="5" goto RUN_PROJECT_MASTER
if "%choice%"=="6" goto RUN_SUPPLIER_MASTER
if "%choice%"=="7" goto RUN_POWERBI_EXPORT
if "%choice%"=="8" goto END_SCRIPT

:: If the user types an invalid number
echo.
echo ⚠️ Invalid input. Please type a number between 1 and 8.
pause
goto MAIN_MENU


:RUN_FULL_PIPELINE
cls
echo Launching Master Orchestrator...
%PYTHON_EXE% src\spend_core_harmonizer.py
echo.
pause
goto MAIN_MENU

:RUN_GL_ONLY
cls
echo 📘 Launching General Ledger (GL) Engine Standalone...
%PYTHON_EXE% src\engine\gl_engine\gl_runner.py
echo.
pause
goto MAIN_MENU

:RUN_EPO_ONLY
cls
echo 📗 Launching Purchase Order (EPO) Engine Standalone...
%PYTHON_EXE% src\engine\epo_engine\epo_runner.py
echo.
pause
goto MAIN_MENU

:RUN_HARMONIZER_ONLY
cls
echo 🥇 Compiling Silver Models into Gold DuckDB...
%PYTHON_EXE% src\spend_core_harmonizer.py --gold-only
echo.
pause
goto MAIN_MENU

:RUN_PROJECT_MASTER
cls
echo 📊 Updating Project Master Definition...
%PYTHON_EXE% src\engine\master_engine\project_master.py
echo.
pause
goto MAIN_MENU

:RUN_SUPPLIER_MASTER
cls
echo 🏢 Updating Supplier Master Definition...
%PYTHON_EXE% src\engine\master_engine\supplier_master.py
echo.
pause
goto MAIN_MENU

:RUN_POWERBI_EXPORT
cls
echo Exporting Gold to Power BI star schema (fact + dimensions)...
%PYTHON_EXE% distribution_hub\powerbi_export.py
echo.
pause
goto MAIN_MENU

:END_SCRIPT
exit