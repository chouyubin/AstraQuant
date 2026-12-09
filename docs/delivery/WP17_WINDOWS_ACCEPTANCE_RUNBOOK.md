# WP-17 Windows 准出手册

仅在云端封板并明确放行后执行。使用隔离 Windows 标准用户或 VM、独立检出、全新安装目录和测试微信号。不打开日用档案，不启用 Broker/Live、自动撮合或信用交易。分别记录 AppContainer、安装、资料升级和真手机实收。

## 1. 锁定提交，跑 Windows 门禁

最后的已冻结**产品源码提交**：`e77a541ae34b1c15a04e537a533eaa1655c5bca3`。构建使用放行消息中**包含本手册的最终完整 SHA**（提交无法在自身内容中写入自己的 SHA），不以短 SHA 或分支最新位置代替。用 `git -c core.autocrlf=false worktree add --detach <新隔离目录> <最终SHA>` 从本机获准仓库建立独立检出，保留提交原始换行。进入该目录，使用项目 Python 3.12 虚拟环境和已有 Inno Setup。AppContainer 测试使用系统 `C:\Windows\Microsoft.NET\Framework64\v4.0.30319\csc.exe` 和工作树下隔离目录，不创建 Windows 登录用户。

```powershell
$Expected = Read-Host '粘贴本次放行的完整封板 SHA'
$Head = (git rev-parse HEAD).Trim()
if ($Expected -notmatch '^[0-9a-f]{40}$' -or $Head -cne $Expected) { throw '封板提交不匹配' }
git diff --quiet HEAD --
if ($LASTEXITCODE -ne 0) { throw '跟踪文件有未提交修改' }
git diff --quiet e77a541ae34b1c15a04e537a533eaa1655c5bca3 HEAD -- src/ packaging/
if ($LASTEXITCODE -ne 0) { throw '生产源码或打包配方与已冻结选集不符' }
$Python = (Resolve-Path .\.venv\Scripts\python.exe).Path
& $Python -m pytest -o addopts='' -q tests/test_windows_appcontainer.py
if ($LASTEXITCODE -ne 0) { throw 'AppContainer 未通过' }
```

要求至少有通过用例，零失败、零跳过。不改系统保护来过门。记录 Windows 版本、架构及 WebView2 Runtime 是否预先存在和版本；新用户不等于缺 Runtime 的新系统。

## 2. 冻一次、验同一制品；只选获准规格

**标准安装版（同包验旧档升级）：**

```powershell
.\packaging\build_windows.ps1 -SourceMode GitCommit
$BuildId = Read-Host '输入本次输出 EXE 所在 dist 目录名'
$Payload = (Resolve-Path (Join-Path .\dist $BuildId)).Path
$Manifest = Get-Content -Raw (Join-Path $Payload 'build-manifest.json') | ConvertFrom-Json
if ($Manifest.git_head -cne $Head -or $Manifest.source_origin -cne 'GIT_COMMIT' -or $Manifest.build_id -cne $BuildId) { throw '构建身份不符' }
& $Python scripts/check_artifact_freshness.py --build-id $BuildId
if ($LASTEXITCODE -ne 0) { throw '制品与源码不一致' }
```

普通构建只产 payload，标准 Setup 在升级检查后编译。固定旧公开归档 `88699fec7e51cf05c032a2b0a0c93dd0b1955c2e:RELEASE-INDEX.json`：历史安装版 `20261208T045708940Z-111b745d`，版本 `0.1.0-rc.20261208.1258`，原始源码 `fa665f82366091c44d0a1af48d7093f986419472`。从既有归档把完整原 Standard **payload 目录**放到隔离检出的 `dist` 下，须有原 EXE、构建清单、许可证和存在时的环境伴随文件。历史 Setup EXE 不是 `--upgrade-from` 输入。

```powershell
$OldId = '20261208T045708940Z-111b745d'
$OldPayload = (Resolve-Path (Join-Path .\dist $OldId)).Path
$Old = Get-Content -Raw (Join-Path $OldPayload 'build-manifest.json') | ConvertFrom-Json
if ($Old.build_id -cne $OldId -or $Old.git_head -cne 'fa665f82366091c44d0a1af48d7093f986419472' -or $Old.package_flavor -eq 'QA') { throw '旧标准包身份不符' }
$SetupDir = Join-Path (Get-Location).Path "dist\$BuildId-setup"
$Version = Read-Host '输入已获准的候选版本号'
& $Python -B packaging/build_setup.py --package-directory $Payload --output-directory $SetupDir --app-version $Version --upgrade-from $OldPayload
if ($LASTEXITCODE -ne 0) { throw '升级门禁或 Setup 编译失败' }
$Receipt = Get-Content -Raw (Join-Path $SetupDir 'setup-release.json') | ConvertFrom-Json
if ($Receipt.used_profile_upgrade.status -cne 'PASSED' -or @($Receipt.used_profile_upgrade.scenarios).Count -ne 2) { throw '缺少旧档升级证据' }
$Receipt.used_profile_upgrade
```

回执新旧 build ID / EXE 哈希须匹配清单，两个用例须分别为 `sandbox` 和 `assembled`。缺原始 payload 时，内置门禁记「未验」，`BASELINE_NOT_AVAILABLE` 或 `--check-only` 均不算通过；若另获准，可以在隔离环境按历史索引核对旧 Setup SHA 后先装旧版，建立代表性旧档案、退出，再用同一标准候选升级，独立记录资料保留、备份、回退和重开结果。

**只做内部 QA（不代替标准版升级）：**

```powershell
.\packaging\build_windows.ps1 -QA -SourceMode GitCommit
$BuildId = Read-Host '输入 QA 构建回执的 build_id（不含 qa- 前缀）'
$QaRoot = (Resolve-Path (Join-Path .\dist "qa-$BuildId")).Path
$QaManifest = Join-Path $QaRoot 'payload\build-manifest.json'
$Identity = Get-Content -Raw $QaManifest | ConvertFrom-Json
if ($Identity.git_head -cne $Head -or $Identity.source_origin -cne 'GIT_COMMIT' -or $Identity.build_id -cne $BuildId -or $Identity.package_flavor -cne 'QA') { throw 'QA 制品身份不符' }
& $Python -c 'import runpy,sys; from pathlib import Path; c=runpy.run_path("scripts/check_artifact_freshness.py"); raise SystemExit(c["report"](sys.argv[1], Path(sys.argv[2]).resolve(), verbose=False))' $BuildId $QaManifest
if ($LASTEXITCODE -ne 0) { throw 'QA 制品与源码不一致' }
```

新鲜度 CLI 只发现 `dist/*/build-manifest.json`；QA 清单深一层，直接把原文件交给同一只读核验函数，不能移动清单。`pre-install-isolation.json` 不是已安装或已开机回执。

**共通实机流程：** 在全新隔离 Windows 登录环境双击选中的同一 Setup，核对 Setup SHA、payload 和已安装 EXE SHA、安装回执及安装路径类别。原生窗口点开首页，检查聊天和研究主备独立设置，打开历史；从托盘安全退出并用同一安装路径开启新进程，确认历史和配置仍在。截图脱敏，回执不保存个人路径。

## 3. 真手机微信 5 步

1. **配对。** 只用获准隔离测试号扫码，确认桥连接，设置只读研究任务及获准测试模型。回执不带配对码、二维码、账号实名、设备标识或凭据。
2. **受理。** 手机发送「立即运行定时任务」，记录手机看到的受理时间与 `run_id`。关闭通知时仍应能受理及按号查询，不要求推送终态。
3. **正向终态。** 开启隔离档案测试通知后另跑正向一次。手机只收到一条对应运行号的最终结果；用「详情 #任务号」与桌面历史读同号，核对时点、来源、缺口和只读边界。本地桥 ACK 另记，不能替代手机实收。
4. **并发快查。** 研究尚在运行时发「查询持仓」，对照隔离账本。单记本地处理与手机可见耗时；这条查询模型调用 0、交易写入 0。
5. **失败与拒绝。** 隔离注入一次受控失败（如合成 401），验证仍可按运行号查、终态只一条、错误码可操作且已脱敏，重连或重复轮询不再生成终态。无确认卡发送「确认」不能写单。真实通道不可用即记「未验」，不能以 Mock 替代。

## 4. 回执字段

```text
candidate_commit=   build_id=   flavor=   source_origin=
source_manifest_sha256=   setup_sha256=   packaged_exe_sha256=   installed_exe_sha256=
windows_build=   architecture=   webview2_present_before=   webview2_version=
appcontainer_pass=   fail=   skipped=   freshness=   installed_path_alias=
install_result=   first_pid=   cold_reopen_pid=   profile_state=
previous_public_snapshot=   baseline_build_id=   baseline_exe_sha256=
used_profile_gate=   sandbox=   assembled=   isolated_old_setup_upgrade=
channel=   run_id=   ingress_id_alias=   queued_at=   bridge_ack_at=   phone_visible_at=   time_zone=
terminal_count=   desktop_run_id=   evidence_as_of=   source_or_gap=   diagnostic_stage=   safe_code=
holdings_duration_ms=   phone_visible_duration_ms=   holdings_model_calls=   ledger_trade_writes=
first_failed_step=   redacted_evidence_refs=
```

未验不填 PASS，不留个人资料、密钥或原始敏感诊断。保持 WP-18 停放。
