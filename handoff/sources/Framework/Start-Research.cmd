@echo off
setlocal
set "TEST="
if /I "%~1"=="--check" set "TEST=check"
if /I "%~1"=="--check-recovery" set "TEST=recovery"
if defined TEST echo Local checks only. No background scheduler.
if not defined TEST echo Local research only. Use the designated Chrome profile.
if not defined TEST echo Wait for the local URL below. Press Ctrl+C to stop.
wsl.exe -d Ubuntu-24.04 --cd /home/LOCAL_USER/quant-migration/restore/project --exec /usr/bin/python3 -B -c "import os,sys,runpy;os.chdir('../t7/\u8ba1\u7b97\u7ed3\u679c/Windows-MVP/Framework');sys.path.insert(0,os.getcwd());import journal;journal.check();name={'check':'startup_check.py','recovery':'recovery_drill.py'}.get(sys.argv[1] if sys.argv[1:] else '', 'portal.py');sys.argv=[name];runpy.run_path(name,run_name='__main__')" %TEST%
if errorlevel 1 (
  echo Startup failed. Check WSL, the recovery volume and port 8769.
  if not defined TEST pause
  exit /b 1
)
