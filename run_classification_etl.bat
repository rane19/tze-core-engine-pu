@ECHO OFF
CALL .venv\Scripts\activate.bat

:RUN_DATE_RANGE_INFERENCE
CLS
ECHO ====================================================================
ECHO   DATE-RANGE SPEND CLASSIFICATION (INFERENCE BRIDGE)
ECHO ====================================================================
ECHO.
SET /P START_DATE=Enter Start YYYYMM (e.g., 202601): 
SET /P END_DATE=Enter End YYYYMM (e.g., 202603): 
SET /P ROW_CAP=Enter Row Limit Cap [Default: 3000]: 

IF "%ROW_CAP%"=="" SET ROW_CAP=3000

python -m src.inference_bridge.date_range_classifier --start %START_DATE% --end %END_DATE% --limit %ROW_CAP%
ECHO.
PAUSE