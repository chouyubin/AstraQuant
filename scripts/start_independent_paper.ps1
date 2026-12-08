[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [string]$DataRoot,
    [Parameter(Mandatory = $true)]
    [string]$ProfileRoot,
    [string]$DesktopExecutable
)
$ErrorActionPreference = 'Stop'
$projectRoot = Split-Path -Parent $PSScriptRoot
# Explicit DesktopExecutable selects the frozen/installed desktop; omitting it keeps the original .venv source launch.
$useFrozenDesktop = $PSBoundParameters.ContainsKey('DesktopExecutable')
$venvPython = $null
$resolvedDesktop = $null
if ($useFrozenDesktop) {
    $resolvedDesktop = (Resolve-Path -LiteralPath $DesktopExecutable).ProviderPath
    if (-not (Test-Path -LiteralPath $resolvedDesktop -PathType Leaf) -or
        [IO.Path]::GetExtension($resolvedDesktop) -ine '.exe') {
        throw 'DesktopExecutable must name an existing executable file.'
    }
}
else {
    $venvPython = Join-Path $projectRoot '.venv\Scripts\python.exe'
    if (-not (Test-Path -LiteralPath $venvPython -PathType Leaf)) {
        throw 'The project .venv Python is unavailable.'
    }
}
$resolvedDataRoot = (Resolve-Path -LiteralPath $DataRoot).ProviderPath
$resolvedProfile = (Resolve-Path -LiteralPath $ProfileRoot).ProviderPath
if (-not (Test-Path -LiteralPath $resolvedDataRoot -PathType Container) -or
    -not (Test-Path -LiteralPath $resolvedProfile -PathType Container) -or
    -not (Test-Path -LiteralPath (Join-Path $resolvedDataRoot 'accounts.json') -PathType Leaf)) {
    throw 'An existing independent AccountCatalog data root and profile are required.'
}
$profilesRoot = [IO.Path]::GetFullPath((Join-Path $resolvedDataRoot 'profiles'))
$profileParent = [IO.Path]::GetDirectoryName([IO.Path]::GetFullPath($resolvedProfile))
$profileName = [IO.Path]::GetFileName($resolvedProfile.TrimEnd([char[]]'\/'))
if (-not [StringComparer]::OrdinalIgnoreCase.Equals($profilesRoot, $profileParent) -or
    $profileName -cnotmatch '^profile-[0-9a-f]{32}$') {
    throw 'ProfileRoot must name one managed child directly inside DataRoot/profiles.'
}
# Original desktop/catalog/lease/host gates still validate and open this child.
# This launcher neither provisions an identity nor writes family/cut authority.
$previousDataDir = [Environment]::GetEnvironmentVariable('AQ_NEXT_DATA_DIR', 'Process')
$previousPythonPath = [Environment]::GetEnvironmentVariable('PYTHONPATH', 'Process')
$launchExitCode = 1
try {
    $env:AQ_NEXT_DATA_DIR = $resolvedDataRoot
    if ($useFrozenDesktop) {
        & $resolvedDesktop --profile-root $resolvedProfile
    }
    else {
        $env:PYTHONPATH = Join-Path $projectRoot 'src'
        & $venvPython -m aq_next.desktop --profile-root $resolvedProfile
    }
    $launchExitCode = $LASTEXITCODE
}
finally {
    [Environment]::SetEnvironmentVariable('AQ_NEXT_DATA_DIR', $previousDataDir, 'Process')
    [Environment]::SetEnvironmentVariable('PYTHONPATH', $previousPythonPath, 'Process')
}
exit $launchExitCode
