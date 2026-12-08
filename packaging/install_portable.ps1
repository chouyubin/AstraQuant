[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [ValidateNotNullOrEmpty()]
    [string]$PackageDirectory,

    [Parameter(Mandatory = $true)]
    [ValidateNotNullOrEmpty()]
    [string]$InstallDirectory,

    [switch]$Upgrade,

    [string[]]$ProfileDirectory = @(),

    # Optional typed receipt for Setup, never a caller-supplied package identity.
    [string]$SupportResultFile = ''
)

$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest

# Check before UTF-8/.NET setup: restricted language modes can reject those
# expressions before the native API initializer gets a chance to explain why.
if ([string]$ExecutionContext.SessionState.LanguageMode -ne 'FullLanguage') {
    Write-Error -ErrorAction Continue -Message ('INSTALL_NATIVE_LINK_INSPECTION_UNAVAILABLE: PowerShell language mode is ' + [string]$ExecutionContext.SessionState.LanguageMode + '. Use an administrator-approved installation environment. No install files have been changed.')
    exit 1
}

# A Desktop child started through Python/Inno can inherit PowerShell 7's module
# directories. Correct only this installer process before its first module
# autoload; never write the user/machine environment or execution policy.
if ($PSVersionTable.PSEdition -eq 'Desktop' -and $PSVersionTable.PSVersion.Major -eq 5) {
    $env:PSModulePath = @(
        [IO.Path]::Combine([Environment]::GetFolderPath('MyDocuments'), 'WindowsPowerShell\Modules')
        [IO.Path]::Combine([Environment]::GetFolderPath('ProgramFiles'), 'WindowsPowerShell\Modules')
        [IO.Path]::Combine($PSHOME, 'Modules')
    ) -join [IO.Path]::PathSeparator
}

# Receipts are written as explicit UTF-8 bytes straight to the standard streams.
# Windows PowerShell 5.1 renders localized text (for example the Chinese
# $_.ScriptStackTrace on a zh-CN host) using the OEM code page (GBK/936), which
# corrupts redirected stdout/stderr for UTF-8 consumers. We deliberately do not
# call `chcp` nor mutate [Console]::OutputEncoding: both change shared console
# state and could affect other tools. Writing the bytes ourselves keeps the
# receipts byte-stable on PowerShell 5.1 and 7 on any console code page, with no
# global side effects. The key markers (PORTABLE_INSTALL=PASS/FAIL, "fully
# qualified") are pure ASCII, so they survive even a lossy downstream decode.
$aqUtf8NoBom = New-Object Text.UTF8Encoding($false)

function Write-AqReceiptLine([string]$Text) {
    $aqBytes = $aqUtf8NoBom.GetBytes($Text + [Environment]::NewLine)
    $aqStream = [Console]::OpenStandardOutput()
    $aqStream.Write($aqBytes, 0, $aqBytes.Length)
    $aqStream.Flush()
}

function Write-AqReceiptError([string]$Text) {
    $aqBytes = $aqUtf8NoBom.GetBytes($Text + [Environment]::NewLine)
    $aqStream = [Console]::OpenStandardError()
    $aqStream.Write($aqBytes, 0, $aqBytes.Length)
    $aqStream.Flush()
}

$aqExecutableName = 'QuantVista-Simulation-x64.exe'
$aqSupportStage = 'VALIDATE_PATHS'
$aqSupportErrorCode = ''
$aqSupportRollbackState = 'NOT_STARTED'
$aqSupportManifestHash = 'UNKNOWN'
$aqSupportPackageHash = 'UNKNOWN'
$aqSupportIdentity = 'UNVERIFIED'
$aqSupportHelperExit = 'UNKNOWN'

function Get-AqFullPath([string]$Path) {
    $aqRoot = [IO.Path]::GetPathRoot($Path)
    # IsPathRooted also accepts D:relative and \drive-relative on Windows.
    if ($aqRoot -notmatch '^[A-Za-z]:[\\/]$' -and
        $aqRoot -notmatch '^\\\\[^\\/?\.][^\\/?]*\\[^\\/?]+\\?$') {
        throw "Path must be fully qualified: $Path"
    }
    return [IO.Path]::GetFullPath($Path)
}

function Test-AqReparsePoint([IO.FileSystemInfo]$Item) {
    return (($Item.Attributes -band [IO.FileAttributes]::ReparsePoint) -ne 0)
}

function Assert-AqNoReparseInExistingPath([string]$Path) {
    $aqProbe = $Path
    while (-not (Test-Path -LiteralPath $aqProbe)) {
        $aqParent = [IO.Directory]::GetParent($aqProbe)
        if ($null -eq $aqParent) { break }
        $aqProbe = $aqParent.FullName
    }
    while ($aqProbe) {
        $aqItem = Get-Item -LiteralPath $aqProbe -Force
        if (Test-AqReparsePoint $aqItem) {
            throw "Reparse-point path component is not allowed: $($aqItem.FullName)"
        }
        $aqParent = [IO.Directory]::GetParent($aqProbe)
        if ($null -eq $aqParent) { break }
        $aqProbe = $aqParent.FullName
    }
}

function Assert-AqRegularFile([string]$Path, [string]$Label) {
    $aqItem = Get-Item -LiteralPath $Path -Force
    if ($aqItem.PSIsContainer -or (Test-AqReparsePoint $aqItem)) {
        throw "$Label must be a regular file: $Path"
    }
}

function Initialize-AqNativeLinkCount {
    if ('AqPortableNative' -as [type]) { return }
    $aqLanguageMode = [string]$ExecutionContext.SessionState.LanguageMode
    if ($aqLanguageMode -ne 'FullLanguage') {
        throw "INSTALL_NATIVE_LINK_INSPECTION_UNAVAILABLE: PowerShell language mode is $aqLanguageMode. This installer requires the approved Win32 file-link inspection API. Use an administrator-approved installation environment; no install files have been changed."
    }
    try {
        Add-Type -ErrorAction Stop -TypeDefinition @'
using System;
using System.Runtime.InteropServices;
public static class AqPortableNative {
  [StructLayout(LayoutKind.Sequential)]
  public struct BY_HANDLE_FILE_INFORMATION {
    public uint FileAttributes;
    public System.Runtime.InteropServices.ComTypes.FILETIME CreationTime;
    public System.Runtime.InteropServices.ComTypes.FILETIME LastAccessTime;
    public System.Runtime.InteropServices.ComTypes.FILETIME LastWriteTime;
    public uint VolumeSerialNumber;
    public uint FileSizeHigh;
    public uint FileSizeLow;
    public uint NumberOfLinks;
    public uint FileIndexHigh;
    public uint FileIndexLow;
  }
  [DllImport("kernel32.dll", SetLastError=true)]
  public static extern bool GetFileInformationByHandle(IntPtr handle, out BY_HANDLE_FILE_INFORMATION information);
}
'@
    }
    catch {
        # Report compiler/policy failure at its actual source, before staging
        # or replacing files. Do not retry another host or disable protections.
        $script:aqSupportErrorCode = 'INSTALL_NATIVE_LINK_INSPECTION_UNAVAILABLE'
        $aqFailureId = [string]$_.FullyQualifiedErrorId
        $aqFailureId = $aqFailureId -replace '[^A-Za-z0-9_.,-]', '_'
        if ($aqFailureId.Length -gt 160) { $aqFailureId = $aqFailureId.Substring(0, 160) }
        $aqFailureType = $_.Exception.GetType().Name
        throw "INSTALL_NATIVE_LINK_INSPECTION_UNAVAILABLE: Add-Type could not load the required Win32 file-link inspection API (language_mode=$aqLanguageMode; error_id=$aqFailureId; exception_type=$aqFailureType). Check the PowerShell compiler diagnostic and Windows application-control logs, or use an administrator-approved installation environment. No install files have been changed."
    }
}

function Get-AqHardLinkCount([string]$Path) {
    Initialize-AqNativeLinkCount
    $aqStream = [IO.File]::Open($Path, [IO.FileMode]::Open, [IO.FileAccess]::Read, [IO.FileShare]::Read)
    try {
        $aqInfo = New-Object AqPortableNative+BY_HANDLE_FILE_INFORMATION
        if (-not [AqPortableNative]::GetFileInformationByHandle($aqStream.SafeFileHandle.DangerousGetHandle(), [ref]$aqInfo)) {
            throw "Cannot inspect source executable link count: $Path"
        }
        return [int]$aqInfo.NumberOfLinks
    }
    finally {
        $aqStream.Dispose()
    }
}

function Copy-AqFileCreateNew([string]$Source, [string]$Destination) {
    $aqInput = [IO.File]::Open($Source, [IO.FileMode]::Open, [IO.FileAccess]::Read, [IO.FileShare]::Read)
    try {
        $aqOutput = [IO.File]::Open($Destination, [IO.FileMode]::CreateNew, [IO.FileAccess]::Write, [IO.FileShare]::None)
        try { $aqInput.CopyTo($aqOutput) }
        finally { $aqOutput.Dispose() }
    }
    finally { $aqInput.Dispose() }
}

function Assert-AqInstallNotRunning([string]$ExecutablePath) {
    $aqExpectedPath = [IO.Path]::GetFullPath($ExecutablePath)
    try {
        $aqProcesses = Get-CimInstance -ClassName Win32_Process `
            -Filter "Name='QuantVista-Simulation-x64.exe'" -ErrorAction Stop
    }
    catch {
        throw 'Could not verify that QuantVista has stopped. Close every QuantVista window and retry the upgrade.'
    }
    foreach ($aqProcess in $aqProcesses) {
        if ([string]::IsNullOrWhiteSpace([string]$aqProcess.ExecutablePath)) {
            throw "A QuantVista process is still running or its path cannot be verified (PID $($aqProcess.ProcessId)). Close it and retry."
        }
        if ([IO.Path]::GetFullPath([string]$aqProcess.ExecutablePath) -ieq $aqExpectedPath) {
            throw "QuantVista is still running from the existing install (PID $($aqProcess.ProcessId)). Close the window and retry."
        }
    }
}

function Write-AqBytesCreateNew([byte[]]$Bytes, [string]$Destination) {
    $aqOutput = [IO.File]::Open($Destination, [IO.FileMode]::CreateNew, [IO.FileAccess]::Write, [IO.FileShare]::None)
    try { $aqOutput.Write($Bytes, 0, $Bytes.Length) }
    finally { $aqOutput.Dispose() }
}

function Get-AqSha256([string]$Path) {
    $aqInput = [IO.File]::Open($Path, [IO.FileMode]::Open, [IO.FileAccess]::Read, [IO.FileShare]::Read)
    $aqHash = [Security.Cryptography.SHA256]::Create()
    try { return [BitConverter]::ToString($aqHash.ComputeHash($aqInput)).Replace('-', '') }
    finally { $aqHash.Dispose(); $aqInput.Dispose() }
}

function Write-AqSupportResult([string]$Status) {
    if ([string]::IsNullOrEmpty($SupportResultFile)) { return }
    try {
        $aqSupportPath = Get-AqFullPath $SupportResultFile
        $aqSupportParent = Get-AqFullPath $PackageDirectory
        if ([IO.Path]::GetDirectoryName($aqSupportPath).TrimEnd('\', '/') -ine $aqSupportParent.TrimEnd('\', '/') -or
            [IO.Path]::GetFileName($aqSupportPath) -notmatch '^[A-Za-z0-9._{}-]{1,128}\.aqn-install-support$') {
            throw 'INSTALL_SUPPORT_PATH_INVALID'
        }
        Assert-AqNoReparseInExistingPath $aqSupportPath
        $aqSafeCode = if ($Status -ceq 'SUCCEEDED') { 'NONE' }
            elseif ($aqSupportErrorCode) { $aqSupportErrorCode }
            else { 'INSTALL_' + $aqSupportStage + '_FAILED' }
        # Only code-owned enums and hashes from the validated byte snapshot.
        # No exception/message/stack, command, profile, environment or path.
        $aqSupportLines = @(
            'schema=AQN-PORTABLE-INSTALL-SUPPORT/1'
            ('status=' + $Status)
            ('stage=' + $aqSupportStage)
            ('error_code=' + $aqSafeCode)
            ('rollback_state=' + $aqSupportRollbackState)
            ('package_identity=' + $aqSupportIdentity)
            ('package_manifest_sha256=' + $aqSupportManifestHash)
            ('package_sha256=' + $aqSupportPackageHash)
            ('helper_exit_code=' + $aqSupportHelperExit)
        )
        $aqSupportBytes = $aqUtf8NoBom.GetBytes(($aqSupportLines -join "`r`n") + "`r`n")
        if ($aqSupportBytes.Length -gt 2048) { throw 'INSTALL_SUPPORT_SIZE_INVALID' }
        Write-AqBytesCreateNew $aqSupportBytes $aqSupportPath
    }
    catch {
        # Diagnostic failures cannot replace the original install result.
        try { Write-AqReceiptError 'INSTALL_SUPPORT_WRITE_FAILED' } catch { }
    }
}

try {
    $aqPackage = Get-AqFullPath $PackageDirectory
    $aqInstall = Get-AqFullPath $InstallDirectory
    if (-not (Test-Path -LiteralPath $aqPackage -PathType Container)) { throw "PackageDirectory must be an existing directory: $aqPackage" }
    if ($Upgrade) {
        if (-not (Test-Path -LiteralPath $aqInstall -PathType Container)) {
            throw "Upgrade requires an existing install directory: $aqInstall"
        }
    } elseif (Test-Path -LiteralPath $aqInstall) {
        throw "InstallDirectory already exists and will not be overwritten: $aqInstall"
    }

    Assert-AqNoReparseInExistingPath $aqPackage
    Assert-AqNoReparseInExistingPath $aqInstall
    $aqPackageItem = Get-Item -LiteralPath $aqPackage -Force
    if (Test-AqReparsePoint $aqPackageItem) { throw "PackageDirectory must not be a reparse point: $aqPackage" }

    $aqSupportStage = 'VALIDATE_PACKAGE'
    $aqManifestPath = Join-Path $aqPackage 'build-manifest.json'
    $aqExePath = Join-Path $aqPackage $aqExecutableName
    $aqEnvironmentPath = Join-Path $aqPackage 'environment.txt'
    foreach ($aqRequiredPath in @($aqManifestPath, $aqExePath)) {
        if (-not (Test-Path -LiteralPath $aqRequiredPath -PathType Leaf)) { throw "Required package file is missing: $aqRequiredPath" }
        Assert-AqNoReparseInExistingPath $aqRequiredPath
        Assert-AqRegularFile $aqRequiredPath 'Package artifact'
    }
    $aqHasEnvironment = Test-Path -LiteralPath $aqEnvironmentPath
    if ($aqHasEnvironment) {
        if (-not (Test-Path -LiteralPath $aqEnvironmentPath -PathType Leaf)) { throw "environment.txt must be a regular file: $aqEnvironmentPath" }
        Assert-AqNoReparseInExistingPath $aqEnvironmentPath
        Assert-AqRegularFile $aqEnvironmentPath 'Optional package artifact'
    }

    # Validate and install the same immutable byte snapshot, even if the source
    # manifest changes later. UTF-8 with an optional BOM is the build format.
    $aqManifestBytes = [IO.File]::ReadAllBytes($aqManifestPath)
    $aqUtf8 = New-Object Text.UTF8Encoding($false, $true)
    $aqManifest = $aqUtf8.GetString($aqManifestBytes).TrimStart([char]0xFEFF) | ConvertFrom-Json
    if ($aqManifest.executable -isnot [string] -or $aqManifest.executable -cne $aqExecutableName) { throw 'Manifest executable must be exactly QuantVista-Simulation-x64.exe.' }
    if ($aqManifest.sha256 -isnot [string] -or $aqManifest.sha256 -notmatch '^[0-9A-Fa-f]{64}$') { throw 'Manifest sha256 must be a 64-character hexadecimal SHA-256.' }
    if ($aqManifest.build_id -isnot [string] -or [string]::IsNullOrWhiteSpace($aqManifest.build_id) -or $aqManifest.git_head -isnot [string] -or [string]::IsNullOrWhiteSpace($aqManifest.git_head)) { throw 'Manifest must contain non-empty build_id and git_head strings.' }
    if ((Get-AqHardLinkCount $aqExePath) -ne 1) { throw 'Source executable must have exactly one hard link.' }
    $aqSourceHash = Get-AqSha256 $aqExePath
    if ($aqSourceHash -cne $aqManifest.sha256.ToUpperInvariant()) {
        $aqSupportErrorCode = 'INSTALL_PACKAGE_HASH_MISMATCH'
        throw 'Source executable SHA-256 does not match build-manifest.json.'
    }

    # New packages declare the readable vendor license. Validate and retain
    # its exact bytes before any destination is created; older manifests have
    # no companions and keep their original installation/receipt shape.
    $aqVerifiedCompanions = @()
    if ($null -ne $aqManifest.PSObject.Properties['companions']) {
        if ($aqManifest.companions -isnot [Array] -or $aqManifest.companions.Count -ne 1) {
            throw 'Manifest companions must contain the declared TradingAgents license.'
        }
        $aqCompanion = $aqManifest.companions[0]
        if ($null -eq $aqCompanion -or
            @($aqCompanion.PSObject.Properties.Name).Count -ne 3 -or
            $aqCompanion.path -cne 'TRADINGAGENTS-LICENSE.txt' -or
            $aqCompanion.source_path -cne 'vendor/TRADINGAGENTS-LICENSE' -or
            $aqCompanion.sha256 -isnot [string] -or
            $aqCompanion.sha256 -notmatch '^[0-9A-Fa-f]{64}$') {
            throw 'Manifest license companion is invalid.'
        }
        $aqCompanionPath = Join-Path $aqPackage 'TRADINGAGENTS-LICENSE.txt'
        if (-not (Test-Path -LiteralPath $aqCompanionPath -PathType Leaf)) {
            throw 'Declared license companion is missing.'
        }
        Assert-AqNoReparseInExistingPath $aqCompanionPath
        Assert-AqRegularFile $aqCompanionPath 'License companion'
        if ((Get-Item -LiteralPath $aqCompanionPath).Length -gt 1048576 -or
            (Get-AqHardLinkCount $aqCompanionPath) -ne 1) {
            throw 'License companion size or link count is invalid.'
        }
        $aqCompanionBytes = [IO.File]::ReadAllBytes($aqCompanionPath)
        $aqCompanionAlgorithm = [Security.Cryptography.SHA256]::Create()
        try {
            $aqCompanionHash = [BitConverter]::ToString($aqCompanionAlgorithm.ComputeHash($aqCompanionBytes)).Replace('-', '')
        } finally { $aqCompanionAlgorithm.Dispose() }
        if ($aqCompanionHash -cne $aqCompanion.sha256.ToUpperInvariant()) {
            throw 'License companion SHA-256 does not match build-manifest.json.'
        }
        $aqVerifiedCompanions += @{
            path = 'TRADINGAGENTS-LICENSE.txt'
            sha256 = $aqCompanionHash
            bytes = $aqCompanionBytes
        }
    } elseif ($null -ne $aqManifest.PSObject.Properties['source_origin'] -and
              $aqManifest.source_origin -ceq 'WORKSPACE') {
        throw 'Workspace packages require a declared license companion.'
    }

    $aqSupportAlgorithm = [Security.Cryptography.SHA256]::Create()
    try { $aqSupportManifestHash = [BitConverter]::ToString($aqSupportAlgorithm.ComputeHash($aqManifestBytes)).Replace('-', '') }
    finally { $aqSupportAlgorithm.Dispose() }
    $aqSupportPackageHash = $aqSourceHash
    $aqSupportIdentity = 'VERIFIED'

    if (-not $Upgrade) {
        $aqSupportStage = 'FRESH_COPY'
        # All package validation is complete before creating the destination.
        New-Item -ItemType Directory -Path $aqInstall -ErrorAction Stop | Out-Null
        Assert-AqNoReparseInExistingPath $aqInstall
        Copy-AqFileCreateNew $aqExePath (Join-Path $aqInstall $aqExecutableName)
        $aqInstalledManifest = Join-Path $aqInstall 'build-manifest.json'
        Write-AqBytesCreateNew $aqManifestBytes $aqInstalledManifest
        if ($aqHasEnvironment) { Copy-AqFileCreateNew $aqEnvironmentPath (Join-Path $aqInstall 'environment.txt') }
        foreach ($aqCompanion in $aqVerifiedCompanions) {
            $aqCompanionTarget = Join-Path $aqInstall $aqCompanion.path
            Write-AqBytesCreateNew $aqCompanion.bytes $aqCompanionTarget
            if ((Get-AqSha256 $aqCompanionTarget) -cne $aqCompanion.sha256) {
                throw 'Installed license companion SHA-256 verification failed.'
            }
        }

        $aqSupportStage = 'FRESH_VERIFY'
        $aqInstalledExe = Join-Path $aqInstall $aqExecutableName
        $aqInstalledHash = Get-AqSha256 $aqInstalledExe
        if ($aqInstalledHash -cne $aqSourceHash) { throw 'Installed executable SHA-256 verification failed.' }
        if ([Convert]::ToBase64String([IO.File]::ReadAllBytes($aqInstalledManifest)) -cne
            [Convert]::ToBase64String($aqManifestBytes)) { throw 'Installed manifest verification failed.' }
        $aqReceipt = [ordered]@{
            build_id = [string]$aqManifest.build_id
            git_head = [string]$aqManifest.git_head
            sha256 = $aqInstalledHash
            install_directory = $aqInstall
            installed_utc = [DateTime]::UtcNow.ToString('o')
            user_paper_uat = 'NOT_READY'
        }
        if ($aqVerifiedCompanions.Count) {
            $aqReceipt.companions = @($aqVerifiedCompanions | ForEach-Object {
                [ordered]@{ path = $_.path; sha256 = $_.sha256 }
            })
        }
        $aqSupportStage = 'FRESH_RECEIPT'
        $aqReceiptPath = Join-Path $aqInstall 'install-receipt.json'
        $aqReceiptBytes = [Text.Encoding]::UTF8.GetBytes(($aqReceipt | ConvertTo-Json -Depth 4))
        Write-AqBytesCreateNew $aqReceiptBytes $aqReceiptPath
        Write-AqReceiptLine "PORTABLE_INSTALL=PASS"
        Write-AqReceiptLine "INSTALL_DIRECTORY=$aqInstall"
        Write-AqReceiptLine "SHA256=$aqInstalledHash"
    }
    else {
        $aqSupportStage = 'VALIDATE_EXISTING_INSTALL'
        # The old folder is verified before any profile is stopped. The candidate
        # is staged beside it, so both directory moves remain on one volume.
        Assert-AqNoReparseInExistingPath $aqInstall
        $aqOldExe = Join-Path $aqInstall $aqExecutableName
        $aqOldManifestPath = Join-Path $aqInstall 'build-manifest.json'
        foreach ($aqOldPath in @($aqOldExe, $aqOldManifestPath)) {
            if (-not (Test-Path -LiteralPath $aqOldPath -PathType Leaf)) {
                throw "Upgrade source is incomplete; the old install remains untouched: $aqOldPath"
            }
            Assert-AqNoReparseInExistingPath $aqOldPath
            Assert-AqRegularFile $aqOldPath 'Existing installation artifact'
        }
        $aqOldManifestBytes = [IO.File]::ReadAllBytes($aqOldManifestPath)
        $aqOldManifest = $aqUtf8.GetString($aqOldManifestBytes).TrimStart([char]0xFEFF) | ConvertFrom-Json
        if ($aqOldManifest.executable -isnot [string] -or $aqOldManifest.executable -cne $aqExecutableName -or
            $aqOldManifest.sha256 -isnot [string] -or $aqOldManifest.sha256 -notmatch '^[0-9A-Fa-f]{64}$' -or
            $aqOldManifest.build_id -isnot [string] -or [string]::IsNullOrWhiteSpace($aqOldManifest.build_id) -or
            $aqOldManifest.git_head -isnot [string] -or [string]::IsNullOrWhiteSpace($aqOldManifest.git_head)) {
            throw 'Existing install manifest is invalid; upgrade stopped before changing files.'
        }
        $aqOldHash = Get-AqSha256 $aqOldExe
        if ($aqOldHash -cne $aqOldManifest.sha256.ToUpperInvariant()) {
            throw 'Existing install executable does not match its manifest; upgrade stopped before changing files.'
        }

        $aqInstallParent = [IO.Directory]::GetParent($aqInstall)
        if ($null -eq $aqInstallParent -or $aqInstall -ieq [IO.Path]::GetPathRoot($aqInstall)) {
            throw 'InstallDirectory must be a child directory, not a drive root.'
        }
        $aqTransactionId = [guid]::NewGuid().ToString('N')
        $aqStage = Join-Path $aqInstallParent.FullName ('.' + [IO.Path]::GetFileName($aqInstall) + '.upgrade-' + $aqTransactionId)
        $aqRollback = $aqInstall + '.rollback-' + $aqTransactionId
        $aqFailed = $aqInstall + '.failed-' + $aqTransactionId
        foreach ($aqTransactionPath in @($aqStage, $aqRollback, $aqFailed)) {
            if (Test-Path -LiteralPath $aqTransactionPath) {
                throw "Upgrade transaction path already exists: $aqTransactionPath"
            }
        }

        $aqSupportStage = 'UPGRADE_STAGE'
        New-Item -ItemType Directory -Path $aqStage -ErrorAction Stop | Out-Null
        Assert-AqNoReparseInExistingPath $aqStage
        Copy-AqFileCreateNew $aqExePath (Join-Path $aqStage $aqExecutableName)
        $aqStageManifest = Join-Path $aqStage 'build-manifest.json'
        Write-AqBytesCreateNew $aqManifestBytes $aqStageManifest
        if ($aqHasEnvironment) { Copy-AqFileCreateNew $aqEnvironmentPath (Join-Path $aqStage 'environment.txt') }
        foreach ($aqCompanion in $aqVerifiedCompanions) {
            $aqStageCompanion = Join-Path $aqStage $aqCompanion.path
            Write-AqBytesCreateNew $aqCompanion.bytes $aqStageCompanion
            if ((Get-AqSha256 $aqStageCompanion) -cne $aqCompanion.sha256) {
                throw 'Staged license companion SHA-256 verification failed.'
            }
        }
        $aqStageExe = Join-Path $aqStage $aqExecutableName
        if ((Get-AqSha256 $aqStageExe) -cne $aqSourceHash -or
            [Convert]::ToBase64String([IO.File]::ReadAllBytes($aqStageManifest)) -cne
            [Convert]::ToBase64String($aqManifestBytes)) {
            throw "Staged package verification failed; existing install remains at $aqInstall. Stage: $aqStage"
        }

        $aqHelperResult = Join-Path $aqStage ('.aqn-upgrade-' + $aqTransactionId + '.json')
        $aqHelperArguments = @('--aqn-internal-prepare-upgrade', '--result-file', $aqHelperResult)
        foreach ($aqProfile in $ProfileDirectory) {
            $aqHelperArguments += @('--profile-root', (Get-AqFullPath $aqProfile))
        }
        $aqSupportStage = 'PRE_UPGRADE_BACKUP'
        & $aqStageExe @aqHelperArguments
        $aqHelperExitCode = $LASTEXITCODE
        if ($aqHelperExitCode -is [int]) { $aqSupportHelperExit = [string]$aqHelperExitCode }
        if ($aqHelperExitCode -ne 0 -or -not (Test-Path -LiteralPath $aqHelperResult -PathType Leaf)) {
            throw "Pre-upgrade backup helper failed (exit $aqHelperExitCode). Existing install remains at $aqInstall; staged candidate: $aqStage"
        }
        Assert-AqNoReparseInExistingPath $aqHelperResult
        Assert-AqRegularFile $aqHelperResult 'Pre-upgrade result'
        $aqPrepare = $aqUtf8.GetString([IO.File]::ReadAllBytes($aqHelperResult)) | ConvertFrom-Json
        if ($null -eq $aqPrepare -or $aqPrepare.schema -cne 'AQN-DESKTOP-UPGRADE-PREPARE/1' -or
            $aqPrepare.can_continue -ne $true -or
            $aqPrepare.status -notin @('SUCCEEDED', 'NO_EXISTING_PROFILES') -or
            $aqPrepare.profiles -isnot [Array]) {
            $aqPrepareCode = if ($null -eq $aqPrepare) { '' } else { [string]$aqPrepare.error_code }
            if ($aqPrepareCode -notmatch '^[A-Z0-9_]{1,96}$') { $aqPrepareCode = 'PROFILE_UPGRADE_BACKUP_NOT_READY' }
            throw "Pre-upgrade backup is not ready ($aqPrepareCode). If QuantVista is open, close it safely or resolve its exit blocker and retry. No install files were replaced; existing install remains at $aqInstall; staged candidate: $aqStage"
        }
        $aqProfileReceipts = @($aqPrepare.profiles)
        foreach ($aqProfileReceipt in $aqProfileReceipts) {
            if ($aqProfileReceipt.profile_id -notmatch '^[0-9a-f]{64}$' -or
                $aqProfileReceipt.bundle_ref -notmatch '^profile-backup-[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$' -or
                $aqProfileReceipt.backup_status -cne 'succeeded') {
                throw "Pre-upgrade backup result is invalid. Existing install remains at $aqInstall; staged candidate: $aqStage"
            }
        }
        Remove-Item -LiteralPath $aqHelperResult -Force

        $aqSupportStage = 'VERIFY_STOPPED'
        Assert-AqInstallNotRunning $aqOldExe
        $aqReceipt = [ordered]@{
            build_id = [string]$aqManifest.build_id
            git_head = [string]$aqManifest.git_head
            sha256 = $aqSourceHash
            install_directory = $aqInstall
            installed_utc = [DateTime]::UtcNow.ToString('o')
            user_paper_uat = 'NOT_READY'
            upgrade = [ordered]@{
                previous_build_id = [string]$aqOldManifest.build_id
                previous_sha256 = $aqOldHash
                rollback_directory = $aqRollback
                pre_upgrade_profiles = @($aqProfileReceipts | ForEach-Object {
                    [ordered]@{ profile_id = $_.profile_id; bundle_ref = $_.bundle_ref }
                })
                rollback_hint = 'Use the rollback_directory shown above: close all QuantVista processes, move the current install folder aside, then move that directory back to install_directory. The original folder and backup bundles are retained.'
            }
        }
        if ($aqVerifiedCompanions.Count) {
            $aqReceipt.companions = @($aqVerifiedCompanions | ForEach-Object {
                [ordered]@{ path = $_.path; sha256 = $_.sha256 }
            })
        }
        $aqSupportStage = 'UPGRADE_RECEIPT'
        $aqReceiptBytes = [Text.Encoding]::UTF8.GetBytes(($aqReceipt | ConvertTo-Json -Depth 8))
        Write-AqBytesCreateNew $aqReceiptBytes (Join-Path $aqStage 'install-receipt.json')

        # Preserve the verified old folder first. Any failed swap retains the
        # candidate separately and attempts to put the original path back.
        $aqSupportStage = 'SWAP_OLD'
        Move-Item -LiteralPath $aqInstall -Destination $aqRollback -ErrorAction Stop
        $aqSupportRollbackState = 'OLD_RETAINED'
        $aqNewMoved = $false
        try {
            $aqSupportStage = 'SWAP_CANDIDATE'
            Move-Item -LiteralPath $aqStage -Destination $aqInstall -ErrorAction Stop
            $aqNewMoved = $true
            $aqSupportStage = 'POST_SWAP_VERIFY'
            Assert-AqNoReparseInExistingPath $aqInstall
            $aqInstalledExe = Join-Path $aqInstall $aqExecutableName
            $aqInstalledManifest = Join-Path $aqInstall 'build-manifest.json'
            if ((Get-AqSha256 $aqInstalledExe) -cne $aqSourceHash -or
                [Convert]::ToBase64String([IO.File]::ReadAllBytes($aqInstalledManifest)) -cne
                [Convert]::ToBase64String($aqManifestBytes)) {
                throw 'Post-swap executable or manifest verification failed.'
            }
        }
        catch {
            $aqCommitError = $_.Exception.Message
            $aqSupportRollbackState = 'RESTORE_REQUIRED'
            $aqFailedMoveError = $null
            $aqRollbackRestoreError = $null
            if ($aqNewMoved -and (Test-Path -LiteralPath $aqInstall)) {
                try { Move-Item -LiteralPath $aqInstall -Destination $aqFailed -ErrorAction Stop }
                catch { $aqFailedMoveError = $_.Exception.Message }
            }
            $aqRollbackRestored = $false
            if (-not (Test-Path -LiteralPath $aqInstall) -and (Test-Path -LiteralPath $aqRollback)) {
                try {
                    Move-Item -LiteralPath $aqRollback -Destination $aqInstall -ErrorAction Stop
                    $aqRollbackRestored = $true
                }
                catch { $aqRollbackRestoreError = $_.Exception.Message }
            }
            if ($aqRollbackRestored) {
                $aqSupportRollbackState = 'RESTORED'
                $aqCandidateLocation = if ($aqNewMoved) { $aqFailed } else { $aqStage }
                throw "Upgrade failed and the previous installation was restored at $aqInstall. Candidate preserved at $aqCandidateLocation. Cause: $aqCommitError"
            }
            $aqRecoveryDetail = if ($aqFailedMoveError) { " Candidate preservation error: $aqFailedMoveError." } else { '' }
            if ($aqRollbackRestoreError) { $aqRecoveryDetail += " Rollback move error: $aqRollbackRestoreError." }
            if ($aqNewMoved -and $aqFailedMoveError) { $aqCandidateLocation = $aqInstall }
            elseif ($aqNewMoved) { $aqCandidateLocation = $aqFailed }
            else { $aqCandidateLocation = $aqStage }
            throw "Upgrade failed. Recover the previous installation from $aqRollback to $aqInstall. Candidate path: $aqCandidateLocation. Cause: $aqCommitError.$aqRecoveryDetail"
        }

        $aqInstalledHash = Get-AqSha256 $aqInstalledExe
        Write-AqReceiptLine 'PORTABLE_INSTALL=PASS'
        Write-AqReceiptLine 'PORTABLE_UPGRADE=PASS'
        Write-AqReceiptLine "INSTALL_DIRECTORY=$aqInstall"
        Write-AqReceiptLine "ROLLBACK_DIRECTORY=$aqRollback"
        Write-AqReceiptLine "SHA256=$aqInstalledHash"
    }
    $aqSupportStage = 'COMPLETE'
    Write-AqSupportResult 'SUCCEEDED'
}
catch {
    $aqOriginalFailure = $_
    Write-AqSupportResult 'FAILED'
    Write-AqReceiptError "PORTABLE_INSTALL=FAIL: $($aqOriginalFailure.Exception.Message) [$($aqOriginalFailure.ScriptStackTrace)]"
    exit 1
}
