param(
    [ValidateSet('Install','Run')][string]$Action = 'Run',
    [Parameter(Mandatory)][ValidateSet('daily','quant','vibe')][string]$Project,
    [string]$Python = '',
    [string]$UpstreamRoot = (Join-Path $PSScriptRoot 'upstream'),
    [string]$StateRoot = (Join-Path $PSScriptRoot 'state'),
    [ValidateRange(1,65535)][int]$QuantApiPort = 8000
)
$ErrorActionPreference = 'Stop'

function Invoke-Checked($Executable, [string[]]$Arguments) {
    & $Executable @Arguments
    if ($LASTEXITCODE -ne 0) { throw "$Executable exited with code $LASTEXITCODE" }
}

$ports = Get-Content -LiteralPath (Join-Path $PSScriptRoot 'native-pages.json') -Raw | ConvertFrom-Json
$port = $ports.$Project
$repository = (Resolve-Path -LiteralPath (Join-Path $UpstreamRoot $Project)).Path
$commits = @{
    daily = '88b577ea1c8a94599ae5748b5b71c77ceb542bc0'
    quant = '6648a33c959de6df00a720e9c392c36a56799832'
    vibe  = '2c4f208e0595a54173f68cdeb264f4709a719e21'
}
$commit = & git -C $repository rev-parse HEAD
if ($LASTEXITCODE -ne 0 -or $commit -ne $commits[$Project]) { throw "$Project upstream checkout does not match the release pin." }
$runtime = Join-Path ([IO.Path]::GetFullPath($StateRoot)) "native-pages/$Project"
New-Item -ItemType Directory -Force -Path $runtime | Out-Null
$venv = Join-Path $runtime 'venv'
$windows = $env:OS -eq 'Windows_NT'
$pythonPath = if ($windows) { Join-Path $venv 'Scripts/python.exe' } else { Join-Path $venv 'bin/python' }
$npmName = if ($windows) { 'npm.cmd' } else { 'npm' }

if ($Action -eq 'Install' -and $Project -ne 'quant') {
    if (-not (Test-Path -LiteralPath $pythonPath)) {
        if (-not $Python) {
            $projectPython = Join-Path $PSScriptRoot '.venv/Scripts/python.exe'
            $Python = if (Test-Path -LiteralPath $projectPython) { $projectPython } else { 'python' }
        }
        Invoke-Checked $Python @('-m', 'venv', $venv)
    }
    if ($Project -eq 'daily') {
        Invoke-Checked $pythonPath @('-m', 'pip', 'install', '-r', (Join-Path $repository 'requirements.txt'))
    } else {
        Invoke-Checked $pythonPath @('-m', 'pip', 'install', '-e', $repository)
    }
    Invoke-Checked $pythonPath @('-m', 'pip', 'check')
}

$frontend = switch ($Project) {
    'daily' { Join-Path $repository 'apps/dsa-web' }
    'quant' { $repository }
    'vibe' { Join-Path $repository 'frontend' }
}
if ($Action -eq 'Install') {
    $npm = (Get-Command $npmName).Source
    Push-Location -LiteralPath $frontend
    try {
        $installArgs = @('ci', '--ignore-scripts', '--no-audit', '--no-fund')
        if ($Project -eq 'quant') { $installArgs += @('--registry', 'https://registry.npmjs.org') }
        Invoke-Checked $npm $installArgs
        if ($Project -ne 'quant') { Invoke-Checked $npm @('run', 'build') }
    } finally { Pop-Location }
    return
}

if (($Project -ne 'quant') -and (-not (Test-Path -LiteralPath $pythonPath))) {
    throw "Run -Action Install -Project $Project first."
}

Push-Location -LiteralPath $repository
try {
    Write-Host "$Project http://127.0.0.1:$port/"
    switch ($Project) {
        'daily' {
            $env:WEBUI_AUTO_BUILD = 'false'
            $env:DATABASE_PATH = Join-Path $runtime 'daily.sqlite'
            Invoke-Checked $pythonPath @('main.py', '--webui-only', '--host', '127.0.0.1', '--port', "$port")
        }
        'quant' {
            $npm = (Get-Command $npmName).Source
            $env:VITE_API_URL = "http://127.0.0.1:$QuantApiPort"
            $env:VITE_WS_BASE_URL = "ws://127.0.0.1:$QuantApiPort"
            Invoke-Checked $npm @('run', 'dev:react', '--workspace', 'QuantMind', '--', '--host', '127.0.0.1', '--port', "$port")
        }
        'vibe' {
            $env:VIBE_TRADING_HOME = $runtime
            Invoke-Checked $pythonPath @('-m', 'cli', 'serve', '--host', '127.0.0.1', '--port', "$port")
        }
    }
} finally { Pop-Location }
