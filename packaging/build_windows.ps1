param(
    [string]$Python = '',
    [switch]$QA,
    [ValidateSet('GitCommit', 'Workspace')]
    [string]$SourceMode = 'GitCommit',
    [switch]$Development,
    [switch]$DevelopmentIncremental,
    [switch]$PrepareDevelopmentPackage,
    [string]$PackageDirectory = ''
)
$ErrorActionPreference = 'Stop'
$aqBuildRoot = Split-Path -Parent $PSScriptRoot
if (-not $Python) { $Python = Join-Path $aqBuildRoot '.venv\Scripts\python.exe' }
if (-not (Test-Path -LiteralPath $Python -PathType Leaf)) { throw 'Project Python environment is required.' }
# Run a native command, stream its output, and return a trustworthy exit code.
# Native stderr must not be allowed to terminate the script early, or the real
# error is swallowed and $LASTEXITCODE stays empty.
function Invoke-Native {
    param([Parameter(Mandatory = $true)][string]$Step, [Parameter(Mandatory = $true)][scriptblock]$Command)
    $previous = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    try {
        & $Command 2>&1 | ForEach-Object { Write-Host $_ }
        $code = $LASTEXITCODE
    } finally {
        $ErrorActionPreference = $previous
    }
    if ($code -ne 0) { throw "$Step failed with exit code $code." }
}
if ($PrepareDevelopmentPackage) {
    if ($QA) { throw 'QA packages require a fresh frozen build; PrepareDevelopmentPackage is not supported.' }
    if ($Development -or $DevelopmentIncremental -or $PSBoundParameters.ContainsKey('SourceMode')) {
        throw 'PrepareDevelopmentPackage selects an existing completed package; it cannot be combined with a build mode.'
    }
    if (-not $PackageDirectory) { throw 'PrepareDevelopmentPackage requires an explicit absolute PackageDirectory.' }
    Invoke-Native -Step 'Prepare selected development installer input' -Command {
        & $Python -B (Join-Path $PSScriptRoot 'build_development.py') --root $aqBuildRoot --prepare-package $PackageDirectory
    }
    return
}
if ($PackageDirectory) { throw 'PackageDirectory is only valid with PrepareDevelopmentPackage.' }
if ($QA -and $SourceMode -ne 'GitCommit') {
    throw 'QA packages require SourceMode GitCommit so the runtime hook and payload share one source commit.'
}
if ($QA -and ($Development -or $DevelopmentIncremental)) {
    throw 'QA packages require a fresh formal frozen build and cannot use the development package path.'
}
# Only a new build reads Git. Preparation must not replace an old binary's
# missing build-time revision with the current checkout revision.
if (-not $QA -and -not (Get-Command git -ErrorAction SilentlyContinue)) {
    throw 'git is required on PATH for a new build. Install git or add it to PATH, then retry.'
}
if ($DevelopmentIncremental -and -not $Development) {
    throw 'DevelopmentIncremental requires Development; release builds keep their original source verification.'
}
if ($Development) {
    $aqDevelopmentArgs = @('--root', $aqBuildRoot)
    if ($DevelopmentIncremental) { $aqDevelopmentArgs += '--incremental' }
    Invoke-Native -Step 'Current workspace portable development build' -Command {
        & $Python -B (Join-Path $PSScriptRoot 'build_development.py') @aqDevelopmentArgs
    }
    return
}
if ($QA) {
    # Skip aliases and Git installations that cannot start on this host.
    $aqSupportedGit = $null
    foreach ($aqGit in (Get-Command git.exe -All -CommandType Application -ErrorAction SilentlyContinue)) {
        try {
            $aqGitVersion = & $aqGit.Source --version 2>$null
        } catch {
            continue
        }
        if ($LASTEXITCODE -eq 0 -and $aqGitVersion -is [string] -and $aqGitVersion -cmatch '^git version [0-9]') {
            $aqSupportedGit = $aqGit.Source
            break
        }
    }
    if (-not $aqSupportedGit) { throw 'QA packaging requires a working git.exe on PATH.' }
    $aqGitDirectory = Split-Path -Parent $aqSupportedGit
    $env:PATH = $aqGitDirectory + [IO.Path]::PathSeparator + $env:PATH
    $aqExpectedGitHead = (& $aqSupportedGit -C $aqBuildRoot rev-parse HEAD).Trim()
    if ($LASTEXITCODE -ne 0 -or $aqExpectedGitHead -cnotmatch '^[0-9a-f]{40,64}$') {
        throw 'QA packaging could not resolve the exact source commit.'
    }
    & $aqSupportedGit -C $aqBuildRoot diff --quiet HEAD --
    if ($LASTEXITCODE -ne 0) {
        throw 'QA packaging requires all tracked source and packaging inputs committed at HEAD.'
    }
    $aqBuildId = (Get-Date).ToUniversalTime().ToString('yyyyMMddTHHmmssfffZ') + '-' + [guid]::NewGuid().ToString('N').Substring(0,8)
    $aqQaRoot = Join-Path $aqBuildRoot ('dist\qa-' + $aqBuildId)
    $aqOutput = Join-Path $aqQaRoot 'payload'
    $aqQaSetupOutput = Join-Path $aqQaRoot 'setup'
    $aqWork = Join-Path $aqBuildRoot ('build\qa-' + $aqBuildId)
} else {
    $aqBuildId = (Get-Date).ToUniversalTime().ToString('yyyyMMddTHHmmssfffZ') + '-' + [guid]::NewGuid().ToString('N').Substring(0,8)
    $aqOutput = Join-Path $aqBuildRoot ('dist\' + $aqBuildId)
    $aqWork = Join-Path $aqBuildRoot ('build\' + $aqBuildId)
}
if ($QA) {
    if (Test-Path -LiteralPath $aqQaRoot) { throw 'QA output directory already exists.' }
    [void][System.IO.Directory]::CreateDirectory($aqQaRoot)
}
# New directories only. Never delete a prior delivery or unrelated build output.
$aqFrozenSource = Join-Path $aqWork 'source'
$aqSourceSnapshot = Join-Path $aqWork 'source-manifest.json'
function Start-AqOutputGuard {
    $guardScript = Join-Path $PSScriptRoot 'freeze_source.py'
    $start = New-Object System.Diagnostics.ProcessStartInfo
    $extension = [System.IO.Path]::GetExtension($Python)
    if ($extension -ieq '.cmd' -or $extension -ieq '.bat') {
        $start.FileName = $env:ComSpec
        $start.Arguments = '/d /s /c ""' + $Python + '" "' + $guardScript + '" --root "' + $aqBuildRoot + '" --hold-build-guard'
    } else {
        $start.FileName = $Python
        $start.Arguments = '"' + $guardScript + '" --root "' + $aqBuildRoot + '" --hold-build-guard'
    }
    $start.WorkingDirectory = $aqBuildRoot
    $start.UseShellExecute = $false
    $start.CreateNoWindow = $true
    $start.RedirectStandardInput = $true
    $start.RedirectStandardOutput = $true
    $start.RedirectStandardError = $true
    $dq = [char]34
    $start.Arguments = $start.Arguments + ' --guard-work ' + $dq + $aqWork + $dq + ' --guard-output ' + $dq + $aqOutput + $dq
    if ($extension -ieq '.cmd' -or $extension -ieq '.bat') { $start.Arguments += $dq }
    Write-Host ("GUARD-DEBUG ARGS: " + $start.Arguments)
    $process = New-Object System.Diagnostics.Process
    $process.StartInfo = $start
    if (-not $process.Start()) { throw 'Failed to start output-directory guard.' }
    $ready = $process.StandardOutput.ReadLine()
    if ($ready -cne 'GUARD_READY') {
        $errorText = $process.StandardError.ReadToEnd()
        $process.Dispose()
        throw "Output-directory guard failed before readiness: $errorText"
    }
    return $process
}

function Assert-AqOutputGuard {
    param([Parameter(Mandatory = $true)]$Process)
    if ($Process.HasExited) {
        $errorText = $Process.StandardError.ReadToEnd()
        throw "Output-directory guard exited before build completion: $errorText"
    }
}
function Stop-AqOutputGuard {
    param([Parameter(Mandatory = $true)]$Process)
    $Process.StandardInput.Close()
    if (-not $Process.WaitForExit(5000)) {
        $Process.Kill()
        $Process.WaitForExit()
        throw 'Output-directory guard did not exit cleanly.'
    }
    $code = $Process.ExitCode
    $errorText = $Process.StandardError.ReadToEnd()
    $Process.Dispose()
    if ($code -ne 0) { throw "Output-directory guard failed with exit code ${code}: $errorText" }
}
$aqOutputGuard = Start-AqOutputGuard
try {
# `Set-Content -Encoding utf8` writes a BOM on Windows PowerShell 5.1 and no BOM
# on PowerShell 7, so the same build produced two different file formats
# depending on which shell ran it.  A plain utf-8 reader (Python, a CI sweep)
# then fails on the BOM variants and, worse, a sweep that skips unparseable
# manifests silently drops them.  Write BOM-less UTF-8 explicitly so the format
# does not depend on the host shell.  The installer already accepts either, so
# this only removes variance; it does not invalidate existing packages.
$aqUtf8NoBom = New-Object System.Text.UTF8Encoding($false)
function Write-AqTextNoBom {
    param([Parameter(Mandatory = $true)][string]$Path, [Parameter(Mandatory = $true)][string]$Content)
    $bytes = $aqUtf8NoBom.GetBytes($Content)
    $stream = New-Object System.IO.FileStream(
        [System.IO.Path]::GetFullPath($Path),
        [System.IO.FileMode]::CreateNew,
        [System.IO.FileAccess]::Write,
        [System.IO.FileShare]::None
    )
    try {
        $stream.Write($bytes, 0, $bytes.Length)
        $stream.Flush($true)
    } finally {
        $stream.Dispose()
    }
}
$aqFrozenSource = Join-Path $aqWork 'source'
$aqSourceSnapshot = Join-Path $aqWork 'source-manifest.json'
$aqFreezeMode = if ($SourceMode -eq 'Workspace') { 'workspace' } else { 'git-commit' }
$aqExpectedSourceOrigin = if ($SourceMode -eq 'Workspace') { 'WORKSPACE' } else { 'GIT_COMMIT' }
Invoke-Native -Step "$SourceMode source freeze" -Command {
    Assert-AqOutputGuard -Process $aqOutputGuard
    & $Python (Join-Path $PSScriptRoot 'freeze_source.py') --root $aqBuildRoot --destination $aqFrozenSource --manifest $aqSourceSnapshot --source-mode $aqFreezeMode --release-manifest (Join-Path $PSScriptRoot 'release-sources.json')
}
Assert-AqOutputGuard -Process $aqOutputGuard
$aqFrozenManifest = Get-Content -LiteralPath $aqSourceSnapshot -Raw | ConvertFrom-Json
if ($aqFrozenManifest.source_origin -cne $aqExpectedSourceOrigin) {
    throw "Frozen source origin '$($aqFrozenManifest.source_origin)' did not match requested mode '$SourceMode'."
}
if ($aqFrozenManifest.source_manifest_sha256 -isnot [string] -or
    $aqFrozenManifest.source_manifest_sha256 -cnotmatch '^[0-9a-f]{64}$') {
    throw 'Frozen source manifest must contain a lowercase SHA-256 digest.'
}
if ($aqFrozenManifest.source_guard.policy -cne 'COMMON_SECRET_LITERALS_V1' -or
    $aqFrozenManifest.source_guard.findings -ne 0 -or
    $aqFrozenManifest.source_guard.sha256 -isnot [string] -or
    $aqFrozenManifest.source_guard.sha256 -cnotmatch '^[0-9a-f]{64}$') {
    throw 'Frozen source guard evidence is missing or invalid.'
}
if ($aqFrozenManifest.release_manifest_path -cne 'packaging/release-sources.json' -or
    $aqFrozenManifest.release_manifest_sha256 -isnot [string] -or
    $aqFrozenManifest.release_manifest_sha256 -cnotmatch '^[0-9a-f]{64}$') {
    throw 'Source freeze must bind the reviewed release-source manifest.'
}
$aqSourceManifest = @($aqFrozenManifest.source_files)
# Collect every declared source module and vendored static resource from the
# frozen snapshot, including optional modules the desktop entry never imports.
$aqDeclaredArchiveArgs = @(
    foreach ($aqSourceFile in $aqSourceManifest) {
        $aqSourcePath = $aqSourceFile.path
        if ($aqSourcePath -cmatch '^vendor/(.+/static/.+)$') {
            $aqVendorResource = Join-Path $aqFrozenSource $aqSourcePath
            $aqVendorArchiveDirectory = $Matches[1].Substring(0, $Matches[1].LastIndexOf('/'))
            '--add-data'
            "$aqVendorResource;$aqVendorArchiveDirectory"
        } elseif ($aqSourcePath -cmatch '^(?:src|vendor)/(.+)\.py$') {
            $aqModule = ($Matches[1] -creplace '/__init__$', '') -creplace '/', '.'
            if ($aqModule -cmatch '^[a-zA-Z_]\w*(\.[a-zA-Z_]\w*)*$') {
                '--hidden-import'
                $aqModule
            }
        }
    }
)
# The free market-data clients and the vendor graph libraries are imported
# lazily inside functions, so PyInstaller's static analysis never sees them.
# Without collecting them the packaged executable cannot fetch any quote (the
# market data route answered 503) and the research graph cannot import.
# The executable icon is compiled from the frozen source tree, where the
# asset is declared in release-sources.json, so the reviewed icon bytes ship
# rather than whatever happens to sit in the working tree.  When the asset
# is absent the build keeps the PyInstaller default instead of failing.
$aqIconPath = Join-Path $aqFrozenSource 'aq_next\static\brand\quantvista.ico'
$aqIconArgs = @()
if (Test-Path -LiteralPath $aqIconPath -PathType Leaf) { $aqIconArgs = @('--icon', $aqIconPath) }
# The CPython runtime installed on this workstation patches ssl.py so that every
# SSLContext loads a CA allow-list next to the module (see
# packaging/ssl_ca_runtime_hook.py).  In a one-file build that module is
# imported from base_library.zip, so the allow-list has to be shipped to the
# extraction root and ssl.__file__ realigned, otherwise the packaged
# application dies in urllib.request.build_opener with
# "FileNotFoundError: [Errno 2] No such file or directory" before it binds a
# port.  Probe the interpreter that is actually packaging the payload; an
# upstream build without the patch simply reports NOT_APPLICABLE.
$aqSslCaArgs = @()
$aqSslCaBundle = & $Python -B -c "import os, ssl; print(os.path.join(os.path.dirname(ssl.__file__), 'codex-rejected-cas.pem'))"
if ($LASTEXITCODE -eq 0 -and $aqSslCaBundle -and
    (Test-Path -LiteralPath $aqSslCaBundle -PathType Leaf)) {
    $aqSslCaHook = Join-Path $PSScriptRoot 'ssl_ca_runtime_hook.py'
    if (-not (Test-Path -LiteralPath $aqSslCaHook -PathType Leaf)) {
        throw 'The committed SSL CA runtime hook is missing.'
    }
    $aqSslCaArgs = @('--add-data', "$aqSslCaBundle;.", '--runtime-hook', $aqSslCaHook)
    Write-Host "BUILD_SSL_CA_BUNDLE=ADDED $aqSslCaBundle"
} else {
    Write-Host 'BUILD_SSL_CA_BUNDLE=NOT_APPLICABLE'
}
$aqRuntimeHookArgs = @()
if ($QA) {
    $aqRuntimeHook = Join-Path $PSScriptRoot 'qa_runtime_hook.py'
    if (-not (Test-Path -LiteralPath $aqRuntimeHook -PathType Leaf)) {
        throw 'The committed QA runtime hook is missing.'
    }
    $aqRuntimeHookArgs = @('--runtime-hook', $aqRuntimeHook)
}
Invoke-Native -Step 'PyInstaller' -Command {
    Assert-AqOutputGuard -Process $aqOutputGuard
    # collect_submodules runs in the generated spec preamble, before Analysis
    # applies --paths. Make both frozen packages importable in that subprocess;
    # restore the calling process environment even if collection/build fails.
    $aqFrozenVendor = Join-Path $aqFrozenSource 'vendor'
    $aqOldPythonPath = [Environment]::GetEnvironmentVariable('PYTHONPATH', 'Process')
    [Environment]::SetEnvironmentVariable('PYTHONPATH', ($aqFrozenSource + [IO.Path]::PathSeparator + $aqFrozenVendor), 'Process')
    try {
    & $Python -m PyInstaller --noconfirm --onefile --noconsole `
      --name QuantVista-Simulation-x64 `
      --copy-metadata segno `
      @aqIconArgs `
      @aqRuntimeHookArgs `
      @aqSslCaArgs `
      --distpath $aqOutput --workpath $aqWork --specpath $aqWork `
      --paths $aqFrozenSource --paths $aqFrozenVendor `
      --add-data "$(Join-Path $aqFrozenSource 'aq_next\static');aq_next/static" `
      @aqDeclaredArchiveArgs `
      --hidden-import pandas `
      --hidden-import openpyxl --hidden-import et_xmlfile --hidden-import stockstats `
      --collect-all webview --collect-submodules tradingagents `
      --collect-all akshare --collect-all efinance --collect-all openpyxl `
      --collect-all py_mini_racer `
      --collect-all langchain_core --collect-all langgraph `
      (Join-Path $aqFrozenSource 'aq_next\desktop.py')
    } finally {
        [Environment]::SetEnvironmentVariable('PYTHONPATH', $aqOldPythonPath, 'Process')
    }
}
Assert-AqOutputGuard -Process $aqOutputGuard
$aqExe = Join-Path $aqOutput 'QuantVista-Simulation-x64.exe'
if (-not (Test-Path -LiteralPath $aqExe -PathType Leaf)) { throw 'Executable missing.' }
Invoke-Native -Step 'Frozen archive verification' -Command {
    Assert-AqOutputGuard -Process $aqOutputGuard
    $aqArchiveVerificationArgs = @('--executable', $aqExe, '--frozen-source-manifest', $aqSourceSnapshot)
    if ($QA) { $aqArchiveVerificationArgs += '--require-qa-runtime-hook' }
    if ($aqSslCaArgs.Count -gt 0) { $aqArchiveVerificationArgs += '--require-ssl-ca-bundle' }
    & $Python (Join-Path $PSScriptRoot 'verify_frozen_archive.py') @aqArchiveVerificationArgs
}
Assert-AqOutputGuard -Process $aqOutputGuard
# PowerShell 5.1 launched from PowerShell 7 can inherit a module path that
# does not contain its Utility module. Hash through .NET on both hosts.
function Get-AqSha256 {
    param([Parameter(Mandatory = $true)][string]$Path)
    $algorithm = [System.Security.Cryptography.SHA256]::Create()
    $stream = [System.IO.File]::OpenRead($Path)
    try {
        return [System.BitConverter]::ToString($algorithm.ComputeHash($stream)).Replace('-', '').ToLowerInvariant()
    } finally {
        $stream.Dispose()
        $algorithm.Dispose()
    }
}
$aqExeHash = Get-AqSha256 -Path $aqExe
$aqQaHookManifest = $null
if ($QA) {
    if ($aqFrozenManifest.git_head -cne $aqExpectedGitHead) {
        throw 'Frozen source commit changed during QA packaging.'
    }
    $aqHookPackagePath = Join-Path $aqOutput 'qa-runtime-hook.py'
    if (Test-Path -LiteralPath $aqHookPackagePath) {
        throw 'QA runtime hook sidecar already exists in the new package directory.'
    }
    [System.IO.File]::Copy($aqRuntimeHook, $aqHookPackagePath, $false)
    $aqQaHookManifest = [ordered]@{
        path = 'qa-runtime-hook.py'
        sha256 = (Get-AqSha256 -Path $aqHookPackagePath)
        archive_member = 'qa_runtime_hook'
        data_root = '%LOCALAPPDATA%\AstraQuant-Next-QA'
        install_root = '%LOCALAPPDATA%\Programs\QuantVista-QA'
    }
}
$aqCompanionManifest = @()
foreach ($aqCompanion in @($aqFrozenManifest.license_companions)) {
    if ($aqCompanion.source -cne 'vendor/TRADINGAGENTS-LICENSE' -or
        $aqCompanion.output -cne 'TRADINGAGENTS-LICENSE.txt') {
        throw 'Frozen source declared an unexpected license companion.'
    }
    $aqCompanionSource = Join-Path $aqFrozenSource 'vendor\TRADINGAGENTS-LICENSE'
    $aqCompanionTarget = Join-Path $aqOutput 'TRADINGAGENTS-LICENSE.txt'
    if (-not (Test-Path -LiteralPath $aqCompanionSource -PathType Leaf)) {
        throw 'Frozen TradingAgents license is missing.'
    }
    if (Test-Path -LiteralPath $aqCompanionTarget) {
        throw 'License companion destination already exists.'
    }
    Assert-AqOutputGuard -Process $aqOutputGuard
    [System.IO.File]::Copy($aqCompanionSource, $aqCompanionTarget, $false)
    $aqCompanionManifest += [ordered]@{
        path = 'TRADINGAGENTS-LICENSE.txt'
        source_path = 'vendor/TRADINGAGENTS-LICENSE'
        sha256 = (Get-AqSha256 -Path $aqCompanionTarget)
    }
}
if ($aqCompanionManifest.Count -ne 1) {
    throw 'Exactly one readable TradingAgents license companion is required.'
}
$aqManifest = [ordered]@{
    build_id = $aqBuildId
    executable = (Split-Path -Leaf $aqExe)
    sha256 = $aqExeHash
    git_head = $aqFrozenManifest.git_head
    source_origin = $aqFrozenManifest.source_origin
    release_manifest_path = $aqFrozenManifest.release_manifest_path
    release_manifest_sha256 = $aqFrozenManifest.release_manifest_sha256
    source_guard = $aqFrozenManifest.source_guard
    source_manifest_sha256 = $aqFrozenManifest.source_manifest_sha256
    source_files = $aqSourceManifest
    companions = $aqCompanionManifest
    user_paper_uat = 'NOT_READY'
    real_provider = 'UNVERIFIED'
    native_ui = 'UNVERIFIED_AT_BUILD'
}
if ($QA) {
    $aqManifest['package_flavor'] = 'QA'
    $aqManifest['qa_runtime_hook'] = $aqQaHookManifest
}
$aqEnvironment = & $Python -m pip freeze
if ($LASTEXITCODE -ne 0) { throw "Environment capture failed: $LASTEXITCODE" }
Assert-AqOutputGuard -Process $aqOutputGuard
Write-AqTextNoBom -Path (Join-Path $aqOutput 'environment.txt') `
    -Content (($aqEnvironment -join [Environment]::NewLine) + [Environment]::NewLine)
# Publish the completion manifest only after all required build steps succeed.
$aqManifestJson = ($aqManifest | ConvertTo-Json -Depth 6) -join [Environment]::NewLine
Assert-AqOutputGuard -Process $aqOutputGuard
Write-AqTextNoBom -Path (Join-Path $aqOutput 'build-manifest.json') `
    -Content ($aqManifestJson + [Environment]::NewLine)
} finally {
    Stop-AqOutputGuard -Process $aqOutputGuard
}
Write-Output "EXE=$aqExe"
Write-Output "SHA256=$($aqManifest.sha256)"
Write-Output "SOURCE_ORIGIN=$($aqManifest.source_origin)"
Write-Output "SOURCE_MANIFEST_SHA256=$($aqManifest.source_manifest_sha256)"
if ($QA) {
    $aqProjectMetadata = Get-Content -LiteralPath (Join-Path $aqBuildRoot 'pyproject.toml') -Raw
    $aqVersionMatch = [regex]::Match($aqProjectMetadata, '(?m)^version\s*=\s*"([0-9][A-Za-z0-9.+_-]{0,63})"\s*$')
    if (-not $aqVersionMatch.Success) { throw 'QA Setup requires one explicit project version in pyproject.toml.' }
    Invoke-Native -Step 'QA Setup compilation' -Command {
        & $Python -B (Join-Path $PSScriptRoot 'build_setup.py') `
          --package-directory $aqOutput --output-directory $aqQaSetupOutput `
          --app-version $aqVersionMatch.Groups[1].Value --qa
    }
    $aqSetupExe = Join-Path $aqQaSetupOutput 'QuantVista-QA-Setup-x64.exe'
    if (-not (Test-Path -LiteralPath $aqSetupExe -PathType Leaf)) { throw 'QA Setup executable is missing.' }
    $aqReceiptPath = Join-Path $aqQaRoot 'pre-install-isolation.json'
    if (Test-Path -LiteralPath $aqReceiptPath) { throw 'QA isolation receipt already exists.' }
    $aqReceipt = [ordered]@{
        schema = 'AQN-QA-PREINSTALL-ISOLATION/1'
        status = 'STATICALLY_VERIFIED_PRE_INSTALL'
        source_commit = $aqFrozenManifest.git_head
        build_id = $aqBuildId
        executable = 'payload/QuantVista-Simulation-x64.exe'
        executable_sha256 = $aqExeHash
        build_manifest = 'payload/build-manifest.json'
        build_manifest_sha256 = (Get-AqSha256 -Path (Join-Path $aqOutput 'build-manifest.json'))
        setup_executable = 'setup/QuantVista-QA-Setup-x64.exe'
        setup_sha256 = (Get-AqSha256 -Path $aqSetupExe)
        qa_runtime_hook_sha256 = $aqQaHookManifest.sha256
        qa_runtime_hook_archive_member = $aqQaHookManifest.archive_member
        runtime_hook_embedded_and_verified = $true
        data_root = '%LOCALAPPDATA%\AstraQuant-Next-QA'
        install_root = '%LOCALAPPDATA%\Programs\QuantVista-QA'
        installer_app_id = '{48B7E461-2D6F-4F98-AC14-53B5B7D02469}'
        standard_install_identity_reused = $false
        install_executed = $false
        application_started = $false
        provider_or_model_called = $false
    }
    $aqReceiptJson = ($aqReceipt | ConvertTo-Json -Depth 5) -join [Environment]::NewLine
    Write-AqTextNoBom -Path $aqReceiptPath -Content ($aqReceiptJson + [Environment]::NewLine)
    Write-Output "QA_ROOT=$aqQaRoot"
    Write-Output "QA_SETUP=$aqSetupExe"
    Write-Output "QA_SETUP_SHA256=$($aqReceipt.setup_sha256)"
    Write-Output "QA_MANIFEST_SHA256=$($aqReceipt.build_manifest_sha256)"
    Write-Output "QA_SOURCE_COMMIT=$($aqReceipt.source_commit)"
    Write-Output "QA_PREINSTALL_RECEIPT=$aqReceiptPath"
}
