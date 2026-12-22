@echo off
setlocal
echo Manual local volume exception check for the active personal subscriber only. No network or scheduling.
wsl.exe -d Ubuntu-24.04 --cd /home/LOCAL_USER/quant-migration/restore/project --exec .venv-qlib/bin/python -B -c "import os,sys,runpy;os.chdir('../t7/\u8ba1\u7b97\u7ed3\u679c/Windows-MVP/Framework');sys.path.insert(0,os.getcwd());runpy.run_path('anomaly_review.py',run_name='__main__')" --manual
exit /b %ERRORLEVEL%
