@echo off
setlocal DisableDelayedExpansion
set "DELIVERY_ID=stage1-cash-paper-20260926-01"
if not defined LOCALAPPDATA goto :failed
if not exist "%LOCALAPPDATA%\" goto :failed
if not exist "%~dp0AstraQuant-Next-Simulation-x64.exe" goto :failed
for %%I in ("%LOCALAPPDATA%") do set "AQ_STAGE1_LOCALAPPDATA=%%~fI"
for %%I in ("%~dp0AstraQuant-Next-Simulation-x64.exe") do set "AQ_STAGE1_EXE=%%~fI"
set "AQ_NEXT_DATA_DIR=%AQ_STAGE1_LOCALAPPDATA%\AstraQuant-Next-Stage1-Experience\%DELIVERY_ID%"
if not exist "%AQ_STAGE1_EXE%" goto :failed
start "" "%AQ_STAGE1_EXE%"
if errorlevel 1 goto :failed
endlocal
exit /b 0

:failed
echo AstraQuant Stage 1 could not verify LOCALAPPDATA or the same-folder EXE. No fallback was started.
endlocal
exit /b 1
