param()

$ErrorActionPreference = 'Stop'
$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
$python = Join-Path $repoRoot '.venv\Scripts\python.exe'
if (-not (Test-Path -LiteralPath $python -PathType Leaf)) {
    throw 'Project venv Python was not found at .venv\Scripts\python.exe.'
}

$runId = [Guid]::NewGuid().ToString('N')
$runRoot = Join-Path $repoRoot "build\aq-tickflow-isolated-dev\$runId"
$profileRoot = Join-Path $runRoot 'profile'
$userRoot = Join-Path $runRoot 'user'
$appDataRoot = Join-Path $userRoot 'roaming'
$localAppDataRoot = Join-Path $userRoot 'local'
$tempRoot = Join-Path $runRoot 'temp'
@($profileRoot, $appDataRoot, $localAppDataRoot, $tempRoot) |
    ForEach-Object { New-Item -ItemType Directory -Path $_ -Force | Out-Null }

$systemRoot = [Environment]::GetEnvironmentVariable('SystemRoot', 'Machine')
if (-not $systemRoot) { throw 'Windows SystemRoot is unavailable.' }
$pythonScripts = Split-Path -Parent $python
$sourceRoot = Join-Path $repoRoot 'src'
$start = [System.Diagnostics.ProcessStartInfo]::new()
$start.FileName = $python
$start.WorkingDirectory = $repoRoot
$start.UseShellExecute = $false
$start.CreateNoWindow = $false
$start.Arguments = "-m aq_next.desktop --profile-root `"$profileRoot`""
$start.EnvironmentVariables.Clear()
$start.EnvironmentVariables['SystemRoot'] = $systemRoot
$start.EnvironmentVariables['WINDIR'] = $systemRoot
$start.EnvironmentVariables['PATH'] = "$pythonScripts;$systemRoot\System32"
$start.EnvironmentVariables['APPDATA'] = $appDataRoot
$start.EnvironmentVariables['LOCALAPPDATA'] = $localAppDataRoot
$start.EnvironmentVariables['USERPROFILE'] = $userRoot
$start.EnvironmentVariables['TEMP'] = $tempRoot
$start.EnvironmentVariables['TMP'] = $tempRoot
$start.EnvironmentVariables['HOMEDRIVE'] = [System.IO.Path]::GetPathRoot($userRoot).TrimEnd('\')
$start.EnvironmentVariables['HOMEPATH'] = $userRoot.Substring($start.EnvironmentVariables['HOMEDRIVE'].Length)
$start.EnvironmentVariables['PYTHONPATH'] = $sourceRoot
$start.EnvironmentVariables['PYTHONDONTWRITEBYTECODE'] = '1'
$start.EnvironmentVariables['AQ_NEXT_DATA_DIR'] = $profileRoot

Write-Host "Starting the isolated development profile: $profileRoot"
Write-Host 'No saved user Key or external model/service configuration is copied into this process.'
Write-Host 'The app opens in its normal local Paper workbench; this launcher does not start Paper.'
$process = [System.Diagnostics.Process]::Start($start)
try {
    $process.WaitForExit()
    exit $process.ExitCode
}
finally {
    $process.Dispose()
}
