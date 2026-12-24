@echo off
setlocal
cd /d "%~dp0"

rem Require an explicit local authorization setting without displaying any secrets.
py -c "import os; from database import load_project_environment; load_project_environment(); raise SystemExit(0 if os.getenv('COLLECTION_AUTHORIZED', '').lower() == 'true' else 1)" >nul 2>&1
if errorlevel 1 (
    echo Collection not started. Set COLLECTION_AUTHORIZED=true in the project-root .env only after confirming automated access is permitted.
    echo This launcher does not enable authorization or bypass a provider refusal.
    pause
    exit /b 10
)

py "%~dp0wingo_research_collector.py" --archive "%~dp0wingo_30s.csv" --output "%~dp0research_data" --target 100000 --interval 180 --collect --authorized --sync-mongo
set "collector_exit=%errorlevel%"
echo.
if not "%collector_exit%"=="0" echo Collector exited with code %collector_exit%.
pause
exit /b %collector_exit%
