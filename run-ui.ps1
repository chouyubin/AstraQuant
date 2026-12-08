param(
    [int]$Port = 8765,
    [string]$Profile = (Join-Path $PSScriptRoot 'data\profile')
)
$ErrorActionPreference = 'Stop'
$env:PYTHONPATH = Join-Path $PSScriptRoot 'src'
$pythonPath = Join-Path $PSScriptRoot '.venv\Scripts\python.exe'
if (-not (Test-Path -LiteralPath $pythonPath)) {
    throw '项目运行环境缺失，请先按照 README.md 安装 .venv 依赖。'
}
& $pythonPath -m aq_next.web --profile $Profile --port $Port
exit $LASTEXITCODE
