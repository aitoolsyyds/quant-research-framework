param(
    [string]$Python = 'python.exe',
    [string]$UpstreamRoot = (Join-Path $PSScriptRoot 'upstream'),
    [string]$Environment = (Join-Path $PSScriptRoot '.venv')
)
$ErrorActionPreference = 'Stop'
function Check-Native { if ($LASTEXITCODE -ne 0) { throw "Previous command failed, exit $LASTEXITCODE" } }
& $Python -c 'import sys; print(sys.version); assert sys.version_info[:2] == (3, 12)'
Check-Native
$repos = @(
    @('daily','ZhuLinsen/daily_stock_analysis','88b577ea1c8a94599ae5748b5b71c77ceb542bc0'),
    @('quant','qusong0627/QuantMind','6648a33c959de6df00a720e9c392c36a56799832'),
    @('vibe','HKUDS/Vibe-Trading','2c4f208e0595a54173f68cdeb264f4709a719e21')
)
New-Item -Path $UpstreamRoot -ItemType Directory -Force | Out-Null
foreach ($repo in $repos) {
    $target = Join-Path $UpstreamRoot $repo[0]
    if (-not (Test-Path -LiteralPath $target)) {
        & git init $target
        Check-Native
        & git -C $target remote add origin ("https://github.com/{0}.git" -f $repo[1])
        Check-Native
        & git -C $target fetch --depth 1 origin $repo[2]
        Check-Native
        & git -C $target checkout --detach FETCH_HEAD
        Check-Native
    }
    $pin = & git -C $target rev-parse HEAD
    Check-Native
    if ($pin -ne $repo[2]) { throw "Upstream checkout version mismatch at $target" }
}
$venvPython = Join-Path $Environment 'Scripts\python.exe'
if (-not (Test-Path -LiteralPath $venvPython)) {
    & $Python -m venv $Environment
    Check-Native
}
$req = Join-Path $PSScriptRoot 'requirements.windows.txt'
if (-not (Test-Path -LiteralPath $req)) { $req = Join-Path $PSScriptRoot 'requirements.in' }
& $venvPython -m pip install -r $req
Check-Native
& $venvPython -m pip check
Check-Native
Write-Output $venvPython
