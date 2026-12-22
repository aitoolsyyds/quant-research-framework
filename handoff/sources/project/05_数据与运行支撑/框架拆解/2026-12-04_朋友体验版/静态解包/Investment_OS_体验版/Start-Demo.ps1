param(
    [string]$Python,
    [ValidateRange(1,65535)][int]$Port = 8765,
    [switch]$Replay
)
$ErrorActionPreference = 'Stop'
$app = Join-Path $PSScriptRoot '首版'
$env:IOS_UPSTREAM = Join-Path $app 'upstream'
$env:PYTHONUTF8 = '1'
$env:OMP_NUM_THREADS = '1'
$env:OPENBLAS_NUM_THREADS = '1'
$env:MLFLOW_DISABLE_AGENT_HINT = '1'
$venv = Join-Path $app '.venv'
$runtime = Join-Path $venv 'Scripts/python.exe'
$ready = Join-Path $venv '.demo-ready'
if (-not (Test-Path -LiteralPath $runtime) -or -not (Test-Path -LiteralPath $ready)) {
    if (-not (Get-Command git.exe -ErrorAction SilentlyContinue)) {
        throw 'Install Git for Windows, then reopen this window.'
    }
    if (-not $Python) {
        $launcher = Get-Command py.exe -ErrorAction SilentlyContinue
        if ($launcher) {
            $Python = & $launcher.Source -3.12 -c 'import sys; print(sys.executable)'
            if ($LASTEXITCODE -ne 0) { throw 'Install 64-bit Python 3.12 for Windows.' }
        } else {
            $Python = 'python.exe'
        }
    }
    & $Python -c 'import struct, sys, platform; assert sys.version_info[:2] == (3, 12) and struct.calcsize("P") == 8 and platform.machine().upper() in ("AMD64", "X86_64"), "Python 3.12 x64 is required"'
    if ($LASTEXITCODE -ne 0) { throw 'Install 64-bit Python 3.12 for Windows.' }
    & (Join-Path $app 'Bootstrap.ps1') -Python $Python -UpstreamRoot $env:IOS_UPSTREAM -Environment $venv
    New-Item -ItemType File -Path $ready -Force | Out-Null
}
$demoArgs = @((Join-Path $app 'share_demo.py'), '--port', "$Port")
if ($Replay) { $demoArgs += '--replay' }
& $runtime @demoArgs
exit $LASTEXITCODE
