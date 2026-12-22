@echo off
setlocal
set "RESULT=1"
echo Checking the local research archive. No network requests or scheduled work.
powershell.exe -NoLogo -NoProfile -NonInteractive -Command "$quantVolume=Get-Volume -DriveLetter C -ErrorAction Stop; if ($quantVolume.UniqueId -notlike '*587afb0a-58f0-4a8e-98a5-5356116a862e*' -or $quantVolume.SizeRemaining -lt 32GB -or $quantVolume.HealthStatus -ne 'Healthy') {exit 1}"
if errorlevel 1 (
    echo Unable to verify the Windows recovery volume. No check was run.
    goto finish
)
wsl.exe -d Ubuntu-24.04 --cd /home/LOCAL_USER/quant-migration/restore/project --exec /home/LOCAL_USER/quant-migration/environments34/duckdb/bin/python -IB -c "import os,sys,runpy; os.chdir('../t7/\u8ba1\u7b97\u7ed3\u679c/Windows-MVP/Data'); sys.path.insert(0,os.getcwd()); runpy.run_path('health02.py',run_name='__main__')"
set "RESULT=%ERRORLEVEL%"
if not "%RESULT%"=="0" echo Local check failed. Keep the affected evidence unavailable.
:finish
if /I not "%~1"=="--check" pause
exit /b %RESULT%
