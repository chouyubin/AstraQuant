[CmdletBinding()]
param(
    [ValidateRange(1024, 65535)]
    [int]$Port = 18999
)

$ErrorActionPreference = 'Stop'
$projectRoot = Split-Path -Parent $PSScriptRoot
$serviceRoot = Join-Path $projectRoot 'build\data-services\aktools'
$servicePython = Join-Path $serviceRoot '.venv\Scripts\python.exe'
if (-not (Test-Path -LiteralPath $servicePython -PathType Leaf)) {
    throw 'Install the project-local AKTools environment as documented in DATA_SOURCE_MCP_ARCHITECTURE_REVIEW_20261112.md.'
}
if (Get-NetTCPConnection -State Listen -LocalPort $Port -ErrorAction SilentlyContinue) {
    throw "Port $Port is already in use. Inspect the existing service before starting another instance."
}

$logStamp = Get-Date -Format 'yyyyMMdd-HHmmss-fff'
$stdoutPath = Join-Path $serviceRoot "$logStamp.stdout.log"
$stderrPath = Join-Path $serviceRoot "$logStamp.stderr.log"
$serviceEnvironment = @{
    AKTOOLS_HOST = '127.0.0.1'
    AKTOOLS_TIMEOUT = '10'
    AKTOOLS_CACHE_TTL = '300'
}
$previousEnvironment = @{}
try {
    foreach ($key in $serviceEnvironment.Keys) {
        $previousEnvironment[$key] = [Environment]::GetEnvironmentVariable($key, 'Process')
        [Environment]::SetEnvironmentVariable($key, $serviceEnvironment[$key], 'Process')
    }
    $serviceProcess = Start-Process -FilePath $servicePython -ArgumentList @(
        '-m', 'uvicorn', 'aktools.main:app', '--host', '127.0.0.1', '--port', "$Port"
    ) -WorkingDirectory $serviceRoot -WindowStyle Hidden -PassThru `
        -RedirectStandardOutput $stdoutPath -RedirectStandardError $stderrPath
}
finally {
    foreach ($key in $previousEnvironment.Keys) {
        [Environment]::SetEnvironmentVariable($key, $previousEnvironment[$key], 'Process')
    }
}

$baseUrl = "http://127.0.0.1:$Port"
$version = $null
for ($attempt = 0; $attempt -lt 20; $attempt++) {
    $serviceProcess.Refresh()
    if ($serviceProcess.HasExited) {
        throw "AKTools exited with code $($serviceProcess.ExitCode). See $stderrPath"
    }
    try {
        $version = Invoke-RestMethod -Uri "$baseUrl/version" -TimeoutSec 2
        break
    }
    catch {
        Start-Sleep -Milliseconds 250
    }
}
if ($null -eq $version) {
    throw "AKTools health check did not complete. Inspect process $($serviceProcess.Id) and $stderrPath"
}
[pscustomobject]@{
    ProcessId = $serviceProcess.Id
    Endpoint = "$baseUrl/mcp"
    Version = $version
    Stdout = $stdoutPath
    Stderr = $stderrPath
}
