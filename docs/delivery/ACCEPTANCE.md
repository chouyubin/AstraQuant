# 交付验收清单与证据索引

日期：2026-12-02 · 分支 `product-reset-20261201` · 基线仓库 `C:\Users\Administrator\AstraQuant-route-b-P0-0c130d97`

标注口径（四类，互不替代）：
- **同包实测**：在交付安装包安装出来的实例上跑出来的结果
- **源码实测**：在源码树里跑真实服务/真实模型/真实数据取得的结果
- **受控回归**：自动化测试（单测/契约测试/UI 测试）
- **未验证**：没有证据，不算通过

---

## 一、交付物

| 交付物 | 路径 | 状态 |
|---|---|---|
| Windows x64 安装包 | 见「五、最终构建」 | 待最终构建 |
| 一页启动说明 | `docs/delivery/README.md` | 已写 |
| 本验收清单 | `docs/delivery/ACCEPTANCE.md` | 本文件 |
| 证据截图 | `build/visual-1202/`、`build/final/` | 持续更新 |

## 二、验收矩阵

### M1-1 研究产出「结论 + 意图 + 逐条证据」

| 项 | 状态 | 证据 |
|---|---|---|
| 五角色（行情/基本面/新闻公告/反证/组合汇总）真实跑一轮 | 源码实测 | `build/data/run11`：五角色全部 `LIMITED_ANALYSIS`、`unexecuted_roles=[]`（整轮 `state=PARTIAL`，仅新闻公告角色超时） |
| **角色手里的行情是真实行情** | 源码实测 | role0 输入 MARKET `status=AVAILABLE`、`provider_id=akshare-tencent-sina@1.18.95`、`snapshot_id=PAPER-OBSERVED-85cf329875a91903b6642e05`、7 字段全 AVAILABLE；`limitations` 已无 `MARKET:NOT_PROVIDED` |
| 组合汇总产出方向（BUY/ADD/REDUCE/EXIT/HOLD/ABSTAIN）+ 置信度 + 理由 | 源码实测 | `decisions[0].direction="ABSTAIN"`、`confidence=50`、`decision_schema_id="AQN-RESEARCH-DECISION/1"` |
| 每条结论带证据引用，且引用可解析回真实 `evidence_ref` | 源码实测 | `key_evidence[1]` = `saved-analysis:8a82ce6b…0e41`，claim 为 2026-12-01 的 open/high/low/close，可回溯到同一份快照 |
| 证据不足时给「本轮不下结论」而不是编方向 | 源码实测 | 同上，`ABSTAIN` + `missing_inputs` 9 条 |
| 决策记录持久化、重启后仍在 | 源码实测 | `run_id=LIMITED-02ad86…e17af` 从 `paper-scheduler.sqlite3` 检查点恢复，`restored_from_checkpoint=true` |
| 决策结构契约 | 受控回归 | `tests/test_limited_analysis_decision.py`（7 例） |

### M1-2 首页用自然语言问一只股，就能看到结果

| 项 | 状态 | 证据 |
|---|---|---|
| 首页有「问研究」入口，一句话触发五角色 | 源码实测 | `build/visual-1202/research-1440.png` |
| 结果首帧渲染（不必点按钮） | 源码实测 | `C:\Users\Administrator\aq-wt\expose\build\expose\home-8779.png` |
| 后端 API 真的返回研究结论 | 源码实测 | `GET /api/workbench` → `application.research_team.limited_analysis`（7 键，含 `decisions`） |
| 缺少什么就显示缺什么（人话） | 源码实测 | 截图「数据缺口」区 |
| 前端测试 | 受控回归 | `node --test tests/test_home_research_*.mjs` 14/14 |
| 后端投影测试 | 受控回归 | `tests/test_bootstrap_research_team_projection.py` 8 例 |
| 安装版上也能看到上一轮结论 | **部分验证** | 已定性：把 profile **跨数据根拷贝**后，源构建与安装版都返回 `research_team.status = "NOT_CHECKED"`——跨根拷贝不成立（绑定校验不过），**不是安装版缺陷**。同一账号在**原始数据根**上返回 `LIMITED_ANALYSIS / PARTIAL / decisions=1 ABSTAIN`（`run_id=LIMITED-ffc4833…`）。安装版上要看到该卡片，需在安装版内部创建账户；该项仍算未完成 |

### M1-3 模型自审通过即自动记入（并受确定性硬边界约束）

| 项 | 状态 | 证据 |
|---|---|---|
| 决策自动写入本地账本日志（无需人工确认） | 源码实测 | 调度器 `RESEARCH_FOLLOWUP_RECORDED` 事件，`run_id` 可查 |
| 研究通道永不产生委托 | 源码实测 | `trade_eligible=false`、`orders_created=0`、`broker_capability=false`、`live_capability=false` |
| 自动**下单**（模拟委托） | **未验证/受阻** | 需完整运行资格；见「四、已知缺口」第 1 条 |

### M1-4 模型路线全面开放（云端 + 本地 + 第三方 OpenAI 兼容）

| 项 | 状态 | 证据 |
|---|---|---|
| 8 个厂商预设 | 受控回归 | `tests/test_personal_research_source.py`、`test_model_presets*.py` |
| 个人研究模式不再强制本地 Qwen | 受控回归 | `src/aq_next/data/personal_research_policy.py` 已改；32 passed |
| 云端路线可自动运行 | 受控回归 | `tests/test_model_account_binding_verdict.py` |
| 保存的连接与账户绑定不一致时当场提示 | 源码实测 + 受控回归 | `build/lead-blocker-1201/model-account-binding-roundtrip.json`（8 例） |

### M1-5 数据与时钟

| 项 | 状态 | 证据 |
|---|---|---|
| 默认 NTP 源可靠（原 time.windows.com 3/8 成功 → ntp.aliyun.com 8/8） | 源码实测 | `$env:TEMP\ntp_quality.py`；`fix/trusted-clock` |
| 时钟样本持续续命（60 秒内不被判过期） | 源码实测 | `build/merge-verify/probe`：年龄锯齿 2.4→44.6→2.3 |
| 真实日线取到并进模型 | 源码实测 | `provider_id=akshare-tencent-sina@1.18.95`、`snapshot_id=PAPER-OBSERVED-9a5f…`、close 7.82 |
| 分析角色稳定通过（不因输出预算被切） | 进行中 | 见「四、已知缺口」第 2 条 |

### M1-6 打包与安装

| 项 | 状态 | 证据 |
|---|---|---|
| 构建流水线可跑通 | 同包实测 | `C:\Users\Administrator\aq-wt\release\build\release\REPORT.md` §7 |
| Setup 安装包产出、静默安装 exit 0 | 同包实测 | 安装 5.06 s；`QuantVista-Setup-x64.exe` 83.20 MB |
| 装完能启动、`/health` ready | 同包实测 | 1.76 s；`setup-first-run-1440.png` |
| 卸载干净 | 同包实测 | `unins000.exe /VERYSILENT` 0.72 s，`Removed all? Yes` |
| 不触碰用户既有安装 | 同包实测 | `reg export`/`import` 还原，`DisplayVersion` 回滚一致 |
| **最终代码上重打并复验** | 同包实测 | 见「五、最终构建」：`95277fa` 上重打，安装 4.49 s exit 0，启动窗口 2576×1408，首启 4 步向导与首页均正常渲染 |
| 冻结包能创建 TLS 上下文 | 同包实测 | `FROZEN_SSL_CA_BUNDLE=PASS`；**此前本机构建缺 `packaging/ssl_ca_runtime_hook.py` 时会以 `FileNotFoundError` 弹「无法打开桌面」**，已补入 `95277fa` |
| 静默安装的路径前提 | 同包实测 | 目标目录**不能预先存在**（`INSTALL_TARGET_EXISTS_UNKNOWN`）、**父目录必须存在**（否则 `INSTALL_PATH_REJECTED`）；默认路径安装不受影响 |

## 三、回归基线（受控回归）

| 批次 | 结果 | 说明 |
|---|---|---|
| 时钟探针 | 51 passed | `tests/test_paper_clock_probe.py` |
| 顾问通道 + 决策 | 142 passed | 10 个关键文件合并后 |
| 委托/权限 | 22 passed | `test_config7_advisory_lane` 等 |
| 检查点收据 | 21 passed | 含 8 例新测试 |
| 角色边界 | 8 passed | `tests/test_observation_role_bounds.py` |
| 前端 | 64/64 | `node --test --test-force-exit` |
| 后端投影 | 34 passed | `test_bootstrap_research_team_projection` + `test_paper_bootstrap` |

既有失败（已在干净 HEAD 上交叉验证，非本次引入）：
`test_personal_task_execution.py` 4 条、`test_credit_market_evidence.py` 1 条、`test_workbench_http.py` 4 条、`test_paper_delay*`/`test_paper_source_refresh_worker` 若干、`test_terminal_actions.mjs:246`。

## 四、已知缺口（如实列出，不算通过）

1. **自动模拟委托仍被资格链挡住**。链路：`manual_order_preview` → `PAPER_RUNTIME_QUALIFICATION_REQUIRED`（`paper_application.py:7982`）。剩余缺项：`model.inference`、`market.pit`、`news.coverage`；另有独立硬墙 `paper_runtime_resources.py:7958-7969`（CONFIG/7 的 `paper_fill_ready` 恒 False）。**研究结论与意图正常产出，下单不做假。**

   今晚已把整条链逐层实测到底。**结论：不放宽任何判定时，CONFIG/7 个人模式账户无法产生一笔模拟委托。** 有序拒绝码链：

   | # | 拒绝码 | 位置 | 分类 |
   |---|---|---|---|
   | 1 | `MANUAL_ORDER_PREVIEW_REQUIRED` | `src/aq_next/workbench.py:4685` | 设计前置（两阶段确认） |
   | 2 | `PAPER_RUNTIME_QUALIFICATION_REQUIRED` | `src/aq_next/paper_application.py:7982` | 设计前置（个人模式不走这条） |
   | 3 | `MANUAL_ORDER_PREVIEW_INVALIDATED` | `src/aq_next/runtime.py:9350` ← `execution/coordinator.py:298-299` | **代码缺失（竞态）**：唯一差异 `scheduler_head` `[4,…]` vs `[5,…]` |
   | 4 | `PAPER_DAILY_SCOPE_SOURCE_VIEW_NOT_CURRENT` | `src/aq_next/daily_scope_source.py:58` | 设计前置 |
   | 5 | `PAPER_TRUSTED_CLOCK_REALIGNING` | `src/aq_next/paper_runtime_resources.py:1111` | 设计前置（1s 级瞬态） |
   | 6 | `DIRECTORY_PRIMARY_SOURCE_UNAVAILABLE` | `src/aq_next/data/four_board_directory.py:317` | 真实数据不足（SZSE 端点 5 连打 2 成功） |
   | 7 | `PAPER_DAILY_LISTING_WAITING_OBSERVATION` | `src/aq_next/data/paper_daily_listing.py:80-82` | 真实数据不足 |
   | 8 | `PAPER_DAILY_LISTING_ACQUISITION_NOT_VERIFIED` | `paper_daily_listing.py:151-152` | 真实数据不足 |
   | 9 | `PAPER_CONFIG6_PIT_SOURCE_RIGHTS_NOT_CURRENT` | `src/aq_next/data/paper_market_data.py:3848` | 设计前置 |
   | 10 | `DAILY_LISTING_FACTS_UNAVAILABLE`（包装码） | `execution/coordinator.py:773-776` | **诊断性代码缺失**：把 6–9 塌缩成一个码 |
   | 11 | `RISK_ROUND_NOT_READY` | `paper_application.py:500-503` | **真卡点**：`current_round_key(now)=null`，因 `next_run_at` 停在 `2026-11-27T16:00:00+08:00` |
   | 12 | `MANUAL_ORDER_PREVIEW_NOT_READY`（公共归一） | `execution/coordinator.py:4993/5011` | 只留 `error_code`，丢弃原始 reason |

   **关键正向证据**：`accept8-raw-accept10.json` 中 `manual_order_preview` 返回 `status="PREVIEW_READY"`、`confirmable=true`、`preview_id=P-NiddR1CNYIm0TtvXD4BIIiE-wWZF7qs3`——预览闸已打通，卡在风控轮次。手工委托**不需要**那 3 行依赖（`paper_runtime_qualification.py:1768-1874` 不读依赖表），真正前置是 #11 与 #6–#8。报告：`C:\Users\Administrator\aq-wt\tradegate2\build\tradegate2\REPORT.md`；本轮无产品源码改动。

   **#11 的机制（已读源码定位，2026-12-02 03:40）**：`paper_scheduler.py:4618-4643 current_round_key(reading)` 只认「最近一次 `RUNNING`/`SUCCEEDED` 的任务」，且要求读数落在 `[task.scheduled_for, min(当天 freeze_time, state.next_run_at))` 的同一自然日内；而 `state.next_run_at` 由 `_next_fields`（`:3591-3601`）在 ACTIVATE 时按 `after = clock_lower_watermark` 取「第一个 ≥ after 且尚未创建的槽位」。所以**今天新开的账户是健康的**（实测 `next_run_at = 2026-12-02T16:00:00+08:00`），只有 `clock_lower_watermark` 落后的老账户会**一个接一个地重放错过的历史槽位**（每次泵循环一个），期间 `current_round_key` 指向过去的日期、`RISK_ROUND_NOT_READY` 持续。\n   → 这不是「永久卡死」，但也暴露一个调度语义问题：**错过的槽位应当跳过而不是逐一重放**（用今天的数据跑 11-27 的轮次本身没有意义）。改这条会改变轮次口径，属风控/调度语义变更，**需用户批准**，本轮未动。
2. **本地 4B 模型的输出预算（已修）**：`max_output_tokens=512` 会切断一份完整分析 JSON → `LIMITED_ANALYSIS_OUTPUT_INVALID`。`162adef`（并入 `7024376`）把本地部署下限抬到 1536、路由上界 2048（`providers/openai_compatible.py` 的 `LOCAL_OUTPUT_TOKEN_FLOOR/CEILING`），真机 `market_analyst` 由 `OUTPUT_INVALID` 变 OK（`output_tokens=1154`）。**云端模型不受此限**；本轮真机跑的是 CPU 4B（`-ngl 0`，约 9 token/s，整轮 267 s），云端约 50–100 秒/轮。
3. **公告源覆盖**：巨潮 CNINFO 免 Key 通路已打通（`CNINFO-PUBLIC-OBSERVATION/1`），但 002023 最近 30 天确实无公告（最后一条 2026-10-30），属真实空窗口而非源故障。
4. **安装包未签名**：SmartScreen 会提示未知发布者。
5. **首次启动仍需点一次「继续模拟环境」**：与「首启直达正式模拟账户配置」的目标仍差一步（产品方向 §4.1）。
6. **125%/150% 原生缩放未点验**。
7. **GitCommit 模式编不出标准 Setup**：`freeze_source.py:634` 只在 workspace 分支写 `release_manifest_sha256`（已记录，未改语义）。

## 五、最终构建（2026-12-02 03:45 收尾）

- **安装包绝对路径**：`C:\Users\Administrator\AstraQuant-route-b-P0-0c130d97\dist\setup-final-20261202\QuantVista-Setup-x64.exe`
- **大小**：87,266,872 B（83.22 MB）
- **SHA-256**：`df9f9fedc84ca8f581b20395eaad1b16faf17d0f58d2f7eb67ba73c497045d2c`
- **代码版本**：分支 `product-reset-20261201`，HEAD `95277fa`
- **便携包**（同一次冻结）：`dist\20261201T192445479Z-4b342f57\QuantVista-Simulation-x64.exe`，SHA-256 `3ffb7c84c934ef7ad52eaf5a0e5c5f7a8762541c1b7f693071021df33f14741a`，`SOURCE_ORIGIN=WORKSPACE`，`SOURCE_MANIFEST_SHA256=eebebe5e52efdb930203e19ba4e95fea70ef4b879d0a9e70f5564b424c3d367c`
- **本轮同包实测**：静默安装 exit 0 / 4.49 s；启动后窗口 2576×1408 正常渲染；空数据根 → 4 步首启向导（`build/visual-1202/installed-firstrun.png`）；带已配置账户数据根 → 工作台首页含「问研究」与对话输入区（`build/visual-1202/installed-final.png`）；`FROZEN_SSL_CA_BUNDLE=PASS`。
- **未签名**（NotSigned）：SmartScreen 会提示未知发布者。
- **未在同一包上复验**：卸载、「重启后首帧显示上一轮研究结论」（该卡片在源码构建 8781 端口上验证通过，安装版用人工拷入的测试 profile 未显示，原因未定）、125%/150% 原生缩放、真实买入成交。
- 同包实测：安装耗时 / 首启 `/health` / 截图


## 已知缺陷 · 覆盖安装会失败（2026-12-02 用户实测）

**现象**：已有同 AppId 的 QuantVista 安装时，安装器走 `install_mode=UPGRADE`，在 `native_stage=PRE_UPGRADE_BACKUP` 失败，`native_error_code=INSTALL_PROFILE_PREPARE_FAILED`、`native_prepare_reason=PREASSEMBLY_SOURCE_LAYOUT_UNVERIFIED`，退出码 1，对话框提示「安装准备或升级切换失败」。诊断文件在 `%LOCALAPPDATA%\QuantVista-Setup\Diagnostics\is-*.txt`。

**已确认的边界**：同一份安装包、同一台机器，**先卸载旧安装再装就是 `install_mode=FRESH`，静默安装 exit 0 成功**（实测 `aq-verify4`，`DisplayVersion=0.1.0-rc.20261202b`）。所以这是**升级路径的缺陷**，不是包坏了。

**临时规避（交付给用户的做法）**：先卸载旧版，再装新版。

**代码位置**：`src/aq_next/native_installer.py:874 _run_upgrade_prepare` 调新包的 `--aqn-internal-prepare-upgrade`，返回非零时按 `_UPGRADE_RESULT_ERRORS`（`:80`）映射为 `PREASSEMBLY_SOURCE_LAYOUT_UNVERIFIED`；`:848 _validate_prepare_receipt` 接受 `status=FAILED` + `can_continue=False` 但只认白名单原因码。**修法方向**：让 prepare 在「源布局无法识别」时降级为「不做 preassembly、保留备份、继续安装」，而不是拒绝；需补一条覆盖安装的回归用例。
