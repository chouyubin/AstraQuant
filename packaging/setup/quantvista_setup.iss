; QuantVista Simulation setup script (per-user onefile wrapper)
; Compile for an explicitly selected, already-built package:
; Use packaging/build_setup.py: it validates and binds the selected manifest.
; Package selection is explicit for both development and formal packages.

#ifndef MyQaPackage
#define MyAppName "QuantVista Simulation"
#define MyAppExe "QuantVista-Simulation-x64.exe"
#else
#define MyAppName "QuantVista QA Simulation"
#define MyAppExe "QuantVista-Simulation-x64.exe"
#ifndef MyQaRuntimeHookSha256
  #error MyQaRuntimeHookSha256 must come from the validated QA package
#endif
#if !FileExists(MyPackageDirectory + "\qa-runtime-hook.py")
  #error Selected QA package is missing its verified runtime-hook source
#endif
#endif
#ifndef MyAppVersion
  #error MyAppVersion must be supplied explicitly with /DMyAppVersion
#endif
#ifndef MyPackageDirectory
  #error MyPackageDirectory must be supplied explicitly with /DMyPackageDirectory
#endif
#ifndef MyOutputDirectory
  #error MyOutputDirectory must be supplied explicitly with /DMyOutputDirectory
#endif
#ifndef MyPackageBuildId
  #error MyPackageBuildId must come from the validated selected manifest
#endif
#ifndef MyPackageSha256
  #error MyPackageSha256 must come from the validated selected manifest
#endif
#ifndef MyPackageManifestSha256
  #error MyPackageManifestSha256 must come from the validated selected manifest bytes
#endif
#ifndef MyPackageLicenseSha256
  #error MyPackageLicenseSha256 must come from the validated selected manifest
#endif
#ifndef MyPackageEnvironmentSha256
  #error MyPackageEnvironmentSha256 must be the validated environment SHA-256 or ABSENT
#endif
#if !FileExists(MyPackageDirectory + "\" + MyAppExe)
#ifndef MyQaPackage
  #error Selected package is missing QuantVista-Simulation-x64.exe
#else
  #error Selected QA package is missing QuantVista-Simulation-x64.exe
#endif
#endif
#if !FileExists(MyPackageDirectory + "\build-manifest.json")
  #error Selected package is missing build-manifest.json; prepare the selected package before compiling Setup
#endif
#if !FileExists(MyPackageDirectory + "\TRADINGAGENTS-LICENSE.txt")
  #error Selected package is missing TRADINGAGENTS-LICENSE.txt
#endif
#if FileExists(MyPackageDirectory + "\environment.txt")
  #define MyHasEnvironment
#endif

[Setup]
#ifndef MyQaPackage
AppId={{8F4C2A61-9D3B-4E57-AC12-7B31D40A55E2}}
DefaultDirName={userappdata}\QuantVista
OutputBaseFilename=QuantVista-Setup-x64
#else
AppId={{48B7E461-2D6F-4F98-AC14-53B5B7D02469}}
DefaultDirName={localappdata}\Programs\QuantVista-QA
DisableDirPage=yes
OutputBaseFilename=QuantVista-QA-Setup-x64
#endif
AppName={#MyAppName}
AppVersion={#MyAppVersion}
AppPublisher=星利兴科技
PrivilegesRequired=lowest
OutputDir={#MyOutputDirectory}
Compression=lzma2
SolidCompression=yes
ArchitecturesInstallIn64BitMode=x64compatible
#ifndef MyQaPackage
UninstallDisplayName={#MyAppName}
#else
; Show the exact QA build without changing its installer identity or AppVersion.
VersionInfoProductTextVersion=QA {#MyPackageBuildId} / {#MyAppVersion}
UninstallDisplayName={#MyAppName} [{#MyPackageBuildId}]
#endif
UninstallDisplayIcon={app}\{#MyAppExe}
; The original host-exit owner drains requests and releases profile leases.
; Restart Manager must not force-close or implicitly restart active accounts.
CloseApplications=no
RestartApplications=no

[Files]
; The native installer owns validation and file replacement. Inno must not
; overwrite those verified bytes again after its protected install returns.
Source: "{#MyPackageDirectory}\{#MyAppExe}"; Flags: dontcopy
Source: "{#MyPackageDirectory}\TRADINGAGENTS-LICENSE.txt"; Flags: dontcopy
Source: "{#MyPackageDirectory}\build-manifest.json"; Flags: dontcopy
#ifdef MyHasEnvironment
Source: "{#MyPackageDirectory}\environment.txt"; Flags: dontcopy
#endif
#ifdef MyQaPackage
Source: "{#MyPackageDirectory}\qa-runtime-hook.py"; Flags: dontcopy
#endif

[Icons]
#ifndef MyQaPackage
Name: "{userprograms}\QuantVista\{#MyAppName}"; Filename: "{app}\{#MyAppExe}"
Name: "{userprograms}\QuantVista\卸载 QuantVista Simulation"; Filename: "{uninstallexe}"
Name: "{userdesktop}\{#MyAppName}"; Filename: "{app}\{#MyAppExe}"; Tasks: desktopicon
#else
Name: "{userprograms}\QuantVista QA\{#MyAppName}"; Filename: "{app}\{#MyAppExe}"
Name: "{userprograms}\QuantVista QA\卸载 QuantVista QA Simulation"; Filename: "{uninstallexe}"
Name: "{userdesktop}\{#MyAppName}"; Filename: "{app}\{#MyAppExe}"; Tasks: desktopicon
#endif

[Tasks]
Name: "desktopicon"; Description: "创建桌面快捷方式(&D)"; GroupDescription: "快捷方式:"

#ifndef MyQaPackage
[Run]
Filename: "{app}\{#MyAppExe}"; Description: "启动 {#MyAppName}"; Flags: nowait postinstall skipifsilent
#endif

[UninstallDelete]
#ifndef MyQaPackage
; G3: user data %LOCALAPPDATA%\AstraQuant-Next is intentionally NOT removed.
#else
; QA user data %LOCALAPPDATA%\AstraQuant-Next-QA is intentionally NOT removed.
#endif
; Files copied by the protected installer are not in Inno's [Files] copy log.
; Remove only the exact installed package files, never a directory or profile.
Type: files; Name: "{app}\{#MyAppExe}"
Type: files; Name: "{app}\TRADINGAGENTS-LICENSE.txt"
Type: files; Name: "{app}\build-manifest.json"
Type: files; Name: "{app}\environment.txt"
Type: files; Name: "{app}\install-receipt.json"

[Code]
var
  PackagePrepared: Boolean;
  PreparedInstallDirectory: String;

function SupportGetFileAttributes(FileName: String): LongWord;
  external 'GetFileAttributesW@kernel32.dll stdcall';

function SupportPathHasNoReparse(Path: String): Boolean;
var
  Attributes: LongWord;
  Parent: String;
begin
  Result := False;
  while Path <> '' do
  begin
    Attributes := SupportGetFileAttributes(Path);
    if Attributes <> $FFFFFFFF then
      if ((Attributes and $400) <> 0) or ((Attributes and $10) = 0) then
        Exit;
    Parent := ExtractFileDir(Path);
    if Parent = Path then Break;
    Path := Parent;
  end;
  Result := True;
end;

function SupportEnum(Value, Choices: String): Boolean;
begin
  Result := (Value <> '') and (Pos('|', Value) = 0) and
    (Pos('|' + Value + '|', '|' + Choices + '|') > 0);
end;

function SupportValue(Line, Key: String; var Value: String): Boolean;
begin
  Result := Copy(Line, 1, Length(Key) + 1) = Key + '=';
  if Result then Value := Copy(Line, Length(Key) + 2, Length(Line));
end;

function ReadNativeSupport(FileName: String; ExitCode: Integer): String;
var
  Size, HelperCode: Integer;
  Lines: TArrayOfString;
  Status, Stage, ErrorCode, Rollback, Identity, BuildId, ManifestHash, PackageHash,
    LicenseHash, EnvironmentHash, HelperExit, PrepareReason, PrepareDetail, TargetReason: String;
begin
  Result := 'native_receipt=UNAVAILABLE';
  if FileName = '' then Exit;
  Result := 'native_receipt=MISSING';
  if not FileExists(FileName) then Exit;
  Result := 'native_receipt=INVALID';
  try
    if not FileSize(FileName, Size) then Exit;
    if (Size < 1) or (Size > 3072) then Exit;
    if not LoadStringsFromFile(FileName, Lines) then Exit;
    if (GetArrayLength(Lines) < 12) or (GetArrayLength(Lines) > 14) then Exit;
    if Lines[0] <> 'schema=AQN-NATIVE-INSTALL-SUPPORT/1' then Exit;
    if not SupportValue(Lines[1], 'status', Status) then Exit;
    if not SupportValue(Lines[2], 'stage', Stage) then Exit;
    if not SupportValue(Lines[3], 'error_code', ErrorCode) then Exit;
    if not SupportValue(Lines[4], 'rollback_state', Rollback) then Exit;
    if not SupportValue(Lines[5], 'package_identity', Identity) then Exit;
    if not SupportValue(Lines[6], 'build_id', BuildId) then Exit;
    if not SupportValue(Lines[7], 'package_manifest_sha256', ManifestHash) then Exit;
    if not SupportValue(Lines[8], 'package_sha256', PackageHash) then Exit;
    if not SupportValue(Lines[9], 'license_sha256', LicenseHash) then Exit;
    if not SupportValue(Lines[10], 'environment_sha256', EnvironmentHash) then Exit;
    if not SupportValue(Lines[11], 'helper_exit_code', HelperExit) then Exit;
    if not SupportEnum(Status, 'SUCCEEDED|FAILED') then Exit;
    if not SupportEnum(Stage, 'VALIDATE_PATHS|VALIDATE_PACKAGE|FRESH_COPY|FRESH_VERIFY|FRESH_RECEIPT|' +
        'VALIDATE_EXISTING_INSTALL|UPGRADE_STAGE|PRE_UPGRADE_BACKUP|VERIFY_STOPPED|' +
        'UPGRADE_RECEIPT|SWAP_OLD|SWAP_CANDIDATE|POST_SWAP_VERIFY|COMPLETE') then Exit;
    if not SupportEnum(Rollback, 'NOT_STARTED|OLD_RETAINED|RESTORE_REQUIRED|RESTORED') then Exit;
    if not SupportEnum(ErrorCode, 'NONE|INSTALL_PACKAGE_INVALID|INSTALL_PACKAGE_HASH_MISMATCH|' +
        'INSTALL_NATIVE_LINK_INSPECTION_UNAVAILABLE|INSTALL_PATH_REJECTED|' +
        'INSTALL_TARGET_EXISTS_UNKNOWN|INSTALL_TARGET_CHANGED|INSTALL_PROFILE_PREPARE_FAILED|' +
        'INSTALL_PROCESS_RUNNING|INSTALL_PROCESS_INSPECTION_FAILED|INSTALL_SWAP_FAILED|' +
        'INSTALL_POST_SWAP_VERIFY_FAILED|INSTALL_IO_FAILED|INSTALL_INTERNAL_ERROR') then Exit;
    PrepareReason := '';
    PrepareDetail := '';
    TargetReason := '';
    if GetArrayLength(Lines) >= 13 then
    begin
      if Status <> 'FAILED' then Exit;
      if SupportValue(Lines[12], 'target_reason', TargetReason) then
      begin
        if (Stage <> 'VALIDATE_EXISTING_INSTALL') or
            not SupportEnum(ErrorCode, 'INSTALL_TARGET_EXISTS_UNKNOWN|INSTALL_PATH_REJECTED') or
            not SupportEnum(TargetReason, 'PACKAGE_FILES_MISSING|MANIFEST_MISSING|EXECUTABLE_MISSING|' +
              'MANIFEST_INVALID|EXECUTABLE_INVALID|EXECUTABLE_HASH_MISMATCH') then Exit;
      end
      else
      begin
        if (Stage <> 'PRE_UPGRADE_BACKUP') or
            (ErrorCode <> 'INSTALL_PROFILE_PREPARE_FAILED') then Exit;
        if not SupportValue(Lines[12], 'prepare_reason', PrepareReason) then Exit;
        if not SupportEnum(PrepareReason, 'PAPER_PROFILE_MANIFEST_MISSING|PAPER_PROFILE_PATH_UNTRUSTED|' +
            'PAPER_PROFILE_BINDING_MISMATCH|PAPER_PROFILE_SIZE_INVALID|PAPER_PROFILE_JSON_INVALID|' +
            'PAPER_PROFILE_SCHEMA_INVALID|PROFILE_BACKUP_RESTORE_ATTEMPT_PROFILE_UNVERIFIED|' +
            'PROFILE_BACKUP_RESTORE_ATTEMPT_HISTORY_INVALID|PREASSEMBLY_GENESIS_UNVERIFIED|' +
            'PREASSEMBLY_SOURCE_LAYOUT_UNVERIFIED|PREASSEMBLY_HISTORY_OR_CATALOG_PRESENT|' +
            'PREASSEMBLY_AUTHORITY_HISTORY_PRESENT|PREASSEMBLY_BACKUP_HISTORY_PRESENT|' +
            'PREASSEMBLY_ACCOUNT_OWNER_MISMATCH|PREASSEMBLY_STRATEGY_STATE_UNVERIFIED|' +
            'PREASSEMBLY_SQLITE_INVALID|PREASSEMBLY_SIZE_LIMIT|PREASSEMBLY_SOURCE_CHANGED|' +
            'LEGACY_ASSEMBLED_UPGRADE_SOURCE_BUSY_OR_UNSAFE|LEGACY_ASSEMBLED_UPGRADE_SIZE_LIMIT|' +
            'LEGACY_ASSEMBLED_UPGRADE_SOURCE_CHANGED|LEGACY_ASSEMBLED_UPGRADE_CONTENT_CHANGED|' +
            'LEGACY_ASSEMBLED_UPGRADE_PATH_REJECTED|LEGACY_ASSEMBLED_UPGRADE_PROFILE_STATE_INELIGIBLE|' +
            'LEGACY_ASSEMBLED_UPGRADE_SQLITE_VIEW_BUSY|LEGACY_ASSEMBLED_UPGRADE_SQLITE_VIEW_INVALID|' +
            'LEGACY_ASSEMBLED_UPGRADE_SQLITE_FAMILY_INCOMPLETE|' +
            'PROFILE_UPGRADE_RESULT_ACCESS_DENIED|PROFILE_UPGRADE_RESULT_PATH_REJECTED|' +
            'PROFILE_UPGRADE_RESULT_WRITE_FAILED') then Exit;
      end;
    end;
    if GetArrayLength(Lines) = 14 then
    begin
      if PrepareReason <> 'PREASSEMBLY_SOURCE_LAYOUT_UNVERIFIED' then Exit;
      if not SupportValue(Lines[13], 'prepare_detail', PrepareDetail) then Exit;
      if not SupportEnum(PrepareDetail, 'UNKNOWN_PATH|PATH_TYPE_MISMATCH|ACCOUNT_CONFIGURATION_INVALID|' +
          'SANDBOX_LEDGER_INVALID|SANDBOX_TEAM_INVALID|WEIXIN_STATE_INVALID|' +
          'WEIXIN_CONNECTION_MISSING|WEIXIN_GATEWAY_INVALID') then Exit;
    end;
    if Status = 'SUCCEEDED' then
    begin
      if (ExitCode <> 0) or (Stage <> 'COMPLETE') or (ErrorCode <> 'NONE') or
          (Identity <> 'VERIFIED') then Exit;
    end
    else
    begin
      if (ExitCode = 0) or (Stage = 'COMPLETE') then Exit;
      if ErrorCode = 'NONE' then Exit;
    end;
    if Identity = 'VERIFIED' then
    begin
      if (CompareText(BuildId, '{#MyPackageBuildId}') <> 0) or
          (CompareText(ManifestHash, '{#MyPackageManifestSha256}') <> 0) or
          (CompareText(PackageHash, '{#MyPackageSha256}') <> 0) or
          (CompareText(LicenseHash, '{#MyPackageLicenseSha256}') <> 0) or
          (CompareText(EnvironmentHash, '{#MyPackageEnvironmentSha256}') <> 0) then
      begin
        Result := 'native_receipt=IDENTITY_MISMATCH';
        Exit;
      end;
    end
    else if (Identity <> 'UNVERIFIED') or (BuildId <> 'UNKNOWN') or
        (ManifestHash <> 'UNKNOWN') or (PackageHash <> 'UNKNOWN') or
        (LicenseHash <> 'UNKNOWN') or (EnvironmentHash <> 'UNKNOWN') then Exit;
    if HelperExit = 'UNKNOWN' then Exit;
    HelperCode := StrToInt(HelperExit);
    if (IntToStr(HelperCode) <> HelperExit) or (HelperCode <> ExitCode) then Exit;
    { Only validated fixed fields enter the persistent summary. Never copy the
      raw child receipt, stdout, stderr, exceptions, command or profile files. }
    Result := 'native_receipt=VALID' + #13#10 + 'native_status=' + Status + #13#10 +
      'native_stage=' + Stage + #13#10 + 'native_error_code=' + ErrorCode + #13#10 +
      'native_rollback_state=' + Rollback + #13#10 + 'native_package_identity=' + Identity + #13#10 +
      'native_helper_exit_code=' + HelperExit;
    if PrepareReason <> '' then
      Result := Result + #13#10 + 'native_prepare_reason=' + PrepareReason;
    if PrepareDetail <> '' then
      Result := Result + #13#10 + 'native_prepare_detail=' + PrepareDetail;
    if TargetReason <> '' then
      Result := Result + #13#10 + 'native_target_reason=' + TargetReason;
  except
    Result := 'native_receipt=INVALID';
  end;
end;

function PreassemblyLayoutHint(NativeDetails: String): String;
begin
  Result := '';
  if Pos(#13#10 + 'native_prepare_detail=UNKNOWN_PATH', NativeDetails) > 0 then
    Result := '资料目录中有当前版本无法识别的项目。'
  else if Pos(#13#10 + 'native_prepare_detail=PATH_TYPE_MISMATCH', NativeDetails) > 0 then
    Result := '资料项目的类型与升级预期不符。'
  else if Pos(#13#10 + 'native_prepare_detail=ACCOUNT_CONFIGURATION_INVALID', NativeDetails) > 0 then
    Result := '账户配置资料未通过验证。'
  else if Pos(#13#10 + 'native_prepare_detail=SANDBOX_LEDGER_INVALID', NativeDetails) > 0 then
    Result := '本地沙盒账本未通过验证。'
  else if Pos(#13#10 + 'native_prepare_detail=SANDBOX_TEAM_INVALID', NativeDetails) > 0 then
    Result := '本地沙盒团队资料未通过验证。'
  else if Pos(#13#10 + 'native_prepare_detail=WEIXIN_STATE_INVALID', NativeDetails) > 0 then
    Result := '个人微信状态资料未通过验证。'
  else if Pos(#13#10 + 'native_prepare_detail=WEIXIN_CONNECTION_MISSING', NativeDetails) > 0 then
    Result := '个人微信连接资料不完整。'
  else if Pos(#13#10 + 'native_prepare_detail=WEIXIN_GATEWAY_INVALID', NativeDetails) > 0 then
    Result := '个人微信网关资料未通过验证。';
  if Result <> '' then Result := #13#10 + Result;
end;

function InstallTargetHint(NativeDetails: String): String;
var
  Problem: String;
begin
  Result := '';
  Problem := '';
  if Pos(#13#10 + 'native_target_reason=PACKAGE_FILES_MISSING', NativeDetails) > 0 then
    Problem := '缺少 build-manifest.json 和 {#MyAppExe}。'
  else if Pos(#13#10 + 'native_target_reason=MANIFEST_MISSING', NativeDetails) > 0 then
    Problem := '缺少 build-manifest.json。'
  else if Pos(#13#10 + 'native_target_reason=EXECUTABLE_MISSING', NativeDetails) > 0 then
    Problem := '缺少 {#MyAppExe}。'
  else if Pos(#13#10 + 'native_target_reason=MANIFEST_INVALID', NativeDetails) > 0 then
    Problem := 'build-manifest.json 无法验证。'
  else if Pos(#13#10 + 'native_target_reason=EXECUTABLE_INVALID', NativeDetails) > 0 then
    Problem := '{#MyAppExe} 无法验证。'
  else if Pos(#13#10 + 'native_target_reason=EXECUTABLE_HASH_MISMATCH', NativeDetails) > 0 then
    Problem := '{#MyAppExe} 的校验值与 build-manifest.json 不匹配。'
  else if (Pos(#13#10 + 'native_stage=VALIDATE_EXISTING_INSTALL', NativeDetails) > 0) and
      (Pos(#13#10 + 'native_error_code=INSTALL_PATH_REJECTED', NativeDetails) > 0) then
    Problem := '无法安全访问所选路径。请选择可访问的安装目录。'
  else if (Pos(#13#10 + 'native_stage=FRESH_COPY', NativeDetails) > 0) and
      (Pos(#13#10 + 'native_error_code=INSTALL_TARGET_CHANGED', NativeDetails) > 0) then
    Problem := '所选目录在安装过程中发生变化。请重新检查目录后重试。'
  else if (Pos(#13#10 + 'native_stage=FRESH_COPY', NativeDetails) > 0) and
      (Pos(#13#10 + 'native_error_code=INSTALL_SWAP_FAILED', NativeDetails) > 0) then
    Problem := '无法发布新安装文件。请检查目录权限或占用情况。';
  if Problem <> '' then
  begin
    if Pos(#13#10 + 'native_rollback_state=RESTORE_REQUIRED', NativeDetails) > 0 then
      Problem := Problem + #13#10 + '原目录保留为同级的 .empty- 备份，请保留该目录。';
    Result := '所选安装目录：' + ExpandConstant('{app}') + #13#10 +
      Problem + #13#10 + '请保留现有文件，选择空目录进行新装，或选择完整的 QuantVista 安装目录进行升级。';
  end;
end;

function SetupFailureSupport(Stage, ErrorCode, Identity, LaunchError, ExitCode,
    NativeDetails: String; IsUpgrade: Boolean): String;
var
  Directory, SupportFile, TemporaryFile, Contents, InstallMode, ReceiptHint: String;
begin
  ReceiptHint := '';
  if Pos(#13#10 + 'native_prepare_reason=PROFILE_UPGRADE_RESULT_ACCESS_DENIED', NativeDetails) > 0 then
    ReceiptHint := #13#10 + '升级准备程序无法访问备份结果回执的位置，已保留原版本。'
  else if Pos(#13#10 + 'native_prepare_reason=PROFILE_UPGRADE_RESULT_PATH_REJECTED', NativeDetails) > 0 then
    ReceiptHint := #13#10 + '升级准备程序拒绝备份结果回执路径，已保留原版本。'
  else if Pos(#13#10 + 'native_prepare_reason=PROFILE_UPGRADE_RESULT_WRITE_FAILED', NativeDetails) > 0 then
    ReceiptHint := #13#10 + '升级准备程序未能写入备份结果回执，已保留原版本。';
  Result := ReceiptHint + #13#10 + '安全诊断未能持久保存（SETUP_SUPPORT_WRITE_FAILED）。' +
    '阶段：' + Stage + '；代码：' + ErrorCode + '；启动错误码：' + LaunchError +
    '；进程退出码：' + ExitCode + '；版本：{#MyAppVersion}；候选：{#MyPackageBuildId}。';
  try
#ifndef MyQaPackage
    Directory := ExpandConstant('{localappdata}\QuantVista-Setup\Diagnostics');
#else
    Directory := ExpandConstant('{localappdata}\AstraQuant-Next-QA\setup\Diagnostics');
#endif
    if not SupportPathHasNoReparse(Directory) then Exit;
    if not ForceDirectories(Directory) then Exit;
    if not SupportPathHasNoReparse(Directory) then Exit;
    if IsUpgrade then InstallMode := 'UPGRADE' else InstallMode := 'FRESH';
    Contents := 'schema=AQN-SETUP-SUPPORT/1' + #13#10 +
      'recorded_local_time=' + GetDateTimeString('yyyy-mm-dd hh:nn:ss', '-', ':') + #13#10 +
      'setup_version={#MyAppVersion}' + #13#10 + 'candidate_build_id={#MyPackageBuildId}' + #13#10 +
      'candidate_sha256={#MyPackageSha256}' + #13#10 +
      'candidate_manifest_sha256={#MyPackageManifestSha256}' + #13#10 +
      'candidate_license_sha256={#MyPackageLicenseSha256}' + #13#10 +
      'candidate_environment_sha256={#MyPackageEnvironmentSha256}' + #13#10 +
      'candidate_identity_check=' + Identity + #13#10 + 'install_mode=' + InstallMode + #13#10 +
      'setup_stage=' + Stage + #13#10 + 'setup_error_code=' + ErrorCode + #13#10 +
      'launch_error_code=' + LaunchError + #13#10 + 'process_exit_code=' + ExitCode + #13#10 +
      NativeDetails + #13#10;
    if Length(Contents) > 4096 then Exit;
#ifndef MyQaPackage
    TemporaryFile := GenerateUniqueName(ExpandConstant('{tmp}'), '.aqn-setup-support');
#else
    TemporaryFile := GenerateUniqueName(Directory, '.aqn-setup-support');
#endif
    if not SaveStringToFile(TemporaryFile, Contents, False) then Exit;
    SupportFile := GenerateUniqueName(Directory, '.txt');
    if not CopyFile(TemporaryFile, SupportFile, True) then Exit;
    Result := ReceiptHint + #13#10 + '安全诊断已保存：' + SupportFile + #13#10 +
      '可将此文件提供给支持人员；其中不含账户、凭据或原始异常。';
  except
    { The original failure and exit code remain authoritative if logging fails. }
  end;
end;

function PrepareToInstall(var NeedsRestart: Boolean): String;
var
  InstallerExe: String;
  Arguments: String;
  SupportResultFile: String;
#ifdef MyQaPackage
  QaInstallParent: String;
#endif
  NativeDetails: String;
  ResultCode: Integer;
  IsUpgrade: Boolean;
begin
  Result := '';
#ifdef MyQaPackage
  if CompareText(ExpandConstant('{app}'),
      ExpandConstant('{localappdata}\Programs\QuantVista-QA')) <> 0 then
  begin
    Result := 'QA 安装路径已锁定。请使用默认的独立 QA 安装目录。';
    Exit;
  end;
#endif
  if PackagePrepared then
  begin
    if PreparedInstallDirectory <> ExpandConstant('{app}') then
      Result := '安装文件已经准备到先前选择的目录。请关闭安装程序后重新选择安装位置。';
    Exit;
  end;
  IsUpgrade := FileExists(ExpandConstant('{app}\{#MyAppExe}'));

  { The selected package executable owns validation and same-volume switching.
    The existing candidate upgrade-preparation entry remains the sole profile
    exit, lease, and backup owner. }
  try
    ExtractTemporaryFile('{#MyAppExe}');
    ExtractTemporaryFile('TRADINGAGENTS-LICENSE.txt');
    ExtractTemporaryFile('build-manifest.json');
#ifdef MyQaPackage
    ExtractTemporaryFile('qa-runtime-hook.py');
#endif
#ifdef MyHasEnvironment
    ExtractTemporaryFile('environment.txt');
#endif
  except
    Result := '无法准备所选安装包。现有安装尚未替换，请重新获取完整安装包后重试。' +
      SetupFailureSupport('EXTRACT_PACKAGE', 'SETUP_EXTRACTION_FAILED', 'NOT_CHECKED',
        'NOT_ATTEMPTED', 'NOT_STARTED', 'native_receipt=NOT_EXPECTED', IsUpgrade);
    Exit;
  end;

  { These identities were bound by the builder after its original manifest and
    held-file validation. No runtime command-line identity is accepted. }
  try
    if (CompareText(GetSHA256OfFile(ExpandConstant('{tmp}\build-manifest.json')),
          '{#MyPackageManifestSha256}') <> 0) or
        (CompareText(GetSHA256OfFile(ExpandConstant('{tmp}\{#MyAppExe}')),
          '{#MyPackageSha256}') <> 0) or
        (CompareText(GetSHA256OfFile(ExpandConstant('{tmp}\TRADINGAGENTS-LICENSE.txt')),
          '{#MyPackageLicenseSha256}') <> 0) then
    begin
      Result := '所选安装包身份核对失败，安装尚未执行。' +
        SetupFailureSupport('VERIFY_PACKAGE_IDENTITY', 'SETUP_PACKAGE_IDENTITY_MISMATCH', 'MISMATCH',
          'NOT_ATTEMPTED', 'NOT_STARTED', 'native_receipt=NOT_EXPECTED', IsUpgrade);
      Exit;
    end;
#ifdef MyQaPackage
    if CompareText(GetSHA256OfFile(ExpandConstant('{tmp}\qa-runtime-hook.py')),
        '{#MyQaRuntimeHookSha256}') <> 0 then
    begin
      Result := 'QA runtime isolation hook identity check failed; installation was not started.' +
        SetupFailureSupport('VERIFY_PACKAGE_IDENTITY', 'SETUP_PACKAGE_IDENTITY_MISMATCH', 'MISMATCH',
          'NOT_ATTEMPTED', 'NOT_STARTED', 'native_receipt=NOT_EXPECTED', IsUpgrade);
      Exit;
    end;
#endif
#ifdef MyHasEnvironment
    if CompareText(GetSHA256OfFile(ExpandConstant('{tmp}\environment.txt')),
        '{#MyPackageEnvironmentSha256}') <> 0 then
    begin
      Result := '所选环境清单身份核对失败，安装尚未执行。' +
        SetupFailureSupport('VERIFY_PACKAGE_IDENTITY', 'SETUP_PACKAGE_IDENTITY_MISMATCH', 'MISMATCH',
          'NOT_ATTEMPTED', 'NOT_STARTED', 'native_receipt=NOT_EXPECTED', IsUpgrade);
      Exit;
    end;
#else
    if FileExists(ExpandConstant('{tmp}\environment.txt')) then
    begin
      Result := '检测到未绑定的环境清单，安装尚未执行。' +
        SetupFailureSupport('VERIFY_PACKAGE_IDENTITY', 'SETUP_PACKAGE_IDENTITY_MISMATCH', 'MISMATCH',
          'NOT_ATTEMPTED', 'NOT_STARTED', 'native_receipt=NOT_EXPECTED', IsUpgrade);
      Exit;
    end;
#endif
  except
    Result := '无法核对所选安装包身份，安装尚未执行。' +
      SetupFailureSupport('VERIFY_PACKAGE_IDENTITY', 'SETUP_PACKAGE_IDENTITY_CHECK_FAILED', 'CHECK_FAILED',
        'NOT_ATTEMPTED', 'NOT_STARTED', 'native_receipt=NOT_EXPECTED', IsUpgrade);
    Exit;
  end;
#ifdef MyQaPackage
  { On a new Windows profile, Programs may not exist. Create only this
    fixed parent, not the app directory: the native helper publishes it. }
  QaInstallParent := ExpandConstant('{localappdata}\Programs');
  if not SupportPathHasNoReparse(QaInstallParent) or
      (not DirExists(QaInstallParent) and not CreateDir(QaInstallParent) and
       not DirExists(QaInstallParent)) or
      not SupportPathHasNoReparse(QaInstallParent) then
  begin
    Result := '无法准备独立 QA 安装目录。现有安装未修改。' +
      SetupFailureSupport('PREPARE_QA_INSTALL_PARENT', 'SETUP_QA_INSTALL_PARENT_FAILED',
        'EXTRACTED_HASHES_MATCHED', 'NOT_ATTEMPTED', 'NOT_STARTED',
        'native_receipt=NOT_EXPECTED', IsUpgrade);
    Exit;
  end;
#endif
  try
#ifndef MyQaPackage
    SupportResultFile := GenerateUniqueName(ExpandConstant('{tmp}'), '.aqn-install-support');
#else
    SupportResultFile := ExpandConstant('{localappdata}\AstraQuant-Next-QA\temp');
    if not SupportPathHasNoReparse(SupportResultFile) or
        not ForceDirectories(SupportResultFile) or
        not SupportPathHasNoReparse(SupportResultFile) then
      SupportResultFile := ''
    else
      SupportResultFile := GenerateUniqueName(SupportResultFile, '.aqn-install-support');
#endif
  except
    SupportResultFile := '';
  end;
  if SupportResultFile = '' then
  begin
    Result := '无法创建有限安装支持回执路径，安装尚未执行。' +
      SetupFailureSupport('SUPPORT_PATH', 'SETUP_SUPPORT_PATH_FAILED', 'NOT_CHECKED',
        'NOT_ATTEMPTED', 'NOT_STARTED', 'native_receipt=NOT_EXPECTED', IsUpgrade);
    Exit;
  end;
  InstallerExe := ExpandConstant('{tmp}\{#MyAppExe}');
  Arguments := '--aqn-internal-native-install --package-directory "' +
    ExpandConstant('{tmp}') + '" --install-directory "' + ExpandConstant('{app}') +
    '" --expected-build-id "{#MyPackageBuildId}" --expected-manifest-sha256 ' +
    '"{#MyPackageManifestSha256}" --expected-executable-sha256 "{#MyPackageSha256}"' +
    ' --expected-license-sha256 "{#MyPackageLicenseSha256}"' +
    ' --expected-environment-sha256 "{#MyPackageEnvironmentSha256}"';
#ifdef MyQaPackage
  Arguments := Arguments + ' --qa-package';
#endif
  if SupportResultFile <> '' then
    Arguments := Arguments + ' --support-result-file "' + SupportResultFile + '"';
  if not Exec(InstallerExe, Arguments, ExpandConstant('{tmp}'), SW_HIDE,
      ewWaitUntilTerminated, ResultCode) then
  begin
    Result := '无法启动已提取的包内安装程序。请检查临时目录可用性和 Windows 应用控制记录。现有安装尚未替换。' +
      SetupFailureSupport('LAUNCH_NATIVE_INSTALL', 'SETUP_PROCESS_START_FAILED', 'EXTRACTED_HASHES_MATCHED',
        IntToStr(ResultCode), 'NOT_STARTED', 'native_receipt=NOT_EXPECTED', IsUpgrade);
    Exit;
  end;
  if ResultCode <> 0 then
  begin
    NativeDetails := ReadNativeSupport(SupportResultFile, ResultCode);
    if Pos(#13#10 + 'native_prepare_reason=PREASSEMBLY_SOURCE_LAYOUT_UNVERIFIED', NativeDetails) > 0 then
      Result := '升级前备份无法识别现有资料布局，文件尚未切换，请保留原资料并提供下方诊断。' + #13#10 +
        'PREASSEMBLY_SOURCE_LAYOUT_UNVERIFIED' + PreassemblyLayoutHint(NativeDetails)
    else if (Pos('native_prepare_reason=LEGACY_ASSEMBLED_UPGRADE_SOURCE_BUSY_OR_UNSAFE', NativeDetails) > 0) or
        (Pos('native_prepare_reason=LEGACY_ASSEMBLED_UPGRADE_SOURCE_CHANGED', NativeDetails) > 0) or
        (Pos('native_prepare_reason=LEGACY_ASSEMBLED_UPGRADE_CONTENT_CHANGED', NativeDetails) > 0) or
        (Pos('native_prepare_reason=LEGACY_ASSEMBLED_UPGRADE_SQLITE_VIEW_BUSY', NativeDetails) > 0) then
      Result := '旧账户文件正在使用、发生变化或无法取得稳定的只读快照。请从托盘安全退出 QuantVista，停止写入该资料的同步程序，再重试。'
    else if Pos('native_prepare_reason=LEGACY_ASSEMBLED_UPGRADE_SIZE_LIMIT', NativeDetails) > 0 then
      Result := '旧账户资料超过本版自动备份容量或文件数上限。请保留资料并提供下方诊断。'
    else
      Result := InstallTargetHint(NativeDetails);
    if Result = '' then
      Result := '安装准备或升级切换失败（退出码 ' + IntToStr(ResultCode) +
      '）。请先解决 QuantVista 安全退出或备份提示。' +
      '原安装或同级 rollback 目录会保留，请勿删除。';
    Result := Result +
      SetupFailureSupport('NATIVE_INSTALL', 'SETUP_NATIVE_EXIT_NONZERO', 'EXTRACTED_HASHES_MATCHED',
        'NONE', IntToStr(ResultCode), NativeDetails, IsUpgrade);
    Exit;
  end;
  PackagePrepared := True;
  PreparedInstallDirectory := ExpandConstant('{app}');
end;
