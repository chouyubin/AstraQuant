[CmdletBinding()]
param(
    [ValidateRange(1024, 65535)]
    [int]$Port = 18998
)

$ErrorActionPreference = 'Stop'
$projectRoot = Split-Path -Parent $PSScriptRoot
$modelRoot = Join-Path $projectRoot 'build\local-model-candidate-qwen3.6-35b-a3b'
$runtimeRoot = Join-Path $modelRoot 'runtime\llama-b12244-win-cuda-12.4-x64'
$serverPath = Join-Path $runtimeRoot 'llama-server.exe'
$weightsPath = Join-Path $modelRoot 'weights\Qwen3.6-35B-A3B-Q4_K_M.gguf'
foreach ($requiredPath in @($serverPath, $weightsPath)) {
    if (-not (Test-Path -LiteralPath $requiredPath -PathType Leaf)) {
        throw "Required project-local model file is unavailable: $requiredPath"
    }
}
if (Get-NetTCPConnection -State Listen -LocalPort $Port -ErrorAction SilentlyContinue) {
    throw "Port $Port is already in use. Inspect the existing service before starting another instance."
}

$logStamp = Get-Date -Format 'yyyyMMdd-HHmmss-fff'
$stdoutPath = Join-Path $modelRoot "$logStamp.stdout.log"
$stderrPath = Join-Path $modelRoot "$logStamp.stderr.log"
# One slot shares the 35B weights across the five role requests on this 8 GB GPU.
$modelProcess = Start-Process -FilePath $serverPath -ArgumentList @(
    '-m', ('"{0}"' -f $weightsPath), '--alias', 'qwen3.6-35b-a3b-local',
    '--host', '127.0.0.1', '--port', "$Port", '-ngl', '4', '-t', '8',
    '-c', '8192', '-np', '1', '--reasoning', 'off'
) -WorkingDirectory $runtimeRoot -WindowStyle Hidden -PassThru `
    -RedirectStandardOutput $stdoutPath -RedirectStandardError $stderrPath

$baseUrl = "http://127.0.0.1:$Port"
$startupDeadline = [DateTime]::UtcNow.AddSeconds(120)
$health = $null
while ([DateTime]::UtcNow -lt $startupDeadline) {
    $modelProcess.Refresh()
    if ($modelProcess.HasExited) {
        throw "Qwen server exited with code $($modelProcess.ExitCode). See $stderrPath"
    }
    try {
        $health = Invoke-RestMethod -Uri "$baseUrl/health" -TimeoutSec 2
        if ($health.status -eq 'ok') { break }
    }
    catch {
        $health = $null
    }
    Start-Sleep -Milliseconds 500
}
if ($null -eq $health -or $health.status -ne 'ok') {
    throw "Qwen health check did not complete. Inspect process $($modelProcess.Id) and $stderrPath"
}
[pscustomobject]@{
    ProcessId = $modelProcess.Id
    BaseUrl = "$baseUrl/v1"
    Model = 'qwen3.6-35b-a3b-local'
    ContextTokens = 8192
    ParallelSlots = 1
    Stdout = $stdoutPath
    Stderr = $stderrPath
}
