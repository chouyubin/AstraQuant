# 下一步

## 2026-12-08 · 微信稳定性候选（未正式交付）

[WP-01 至 WP-09 当前实现与验收边界](../planning/WEIXIN_AGENT_STABILITY_SPEC.md)是本次依据。重点修复：调度不重发有不确定结果的整轮研究；原生与 ReAct 兼容严格交替开场及纯文本最终合成；新 Windows 用户可冷安装。受控回归不替代外部微信和供应商实测：当前没有独立微信测试号的收发回执、实际主备模型回执，也没有四板完整且已授权的行情快照。选股明确限自选，Broker/Live 保持关闭。使用同一最终候选在明确授权的独立 Windows 用户和目录验收，不能用旧包的实机记录覆盖后来改动。

## v2 M1–M4 交付后真机待验项

自动化回归（后端 325/325、离线评估 105/105、Agent 评估全绿、前端核心 124/124 + 会话脚本、544 项清单 0 泄露）、隔离 Chromium 实机与覆盖升级验证均已完成。以下真机在线项留待用户本机使用后复核（`broker_enabled=False`、`live_enabled=False`）：
1. **覆盖安装新版安装包**：退出旧版后运行新版 `QuantVista-Setup-x64.exe` 覆盖安装，核对既有沙盒账本、模型配置、平安 Key 与个人微信绑定无损保留。
2. **手机微信端到端实测**：在手机微信发送原句建 1–4 档定时任务、用纯文字 `确认` / `取消` 审批提案或拦截 3 档冷静期委托、对话修改冷静期（如「把冷静期改成3分钟」）、以及创建盘中浮动提醒并验证微信实收。
3. **盘中实网分时与平安优先**：在 A 股交易时段打开首页「分时」与 1/5 分钟周期，观察 15 秒盘中自动刷新、多源分钟故障转移（AKShare/新浪 → 东财 → 腾讯分钟）与平安实时快照/主力资金叠加。

## Sprint 3B · 独立验收

在隔离安装版核对本机与多个云端角色混搭、重启及逐个撤销授权，使用已获授权的外部服务验证真实推理工具协议。用已绑定的个人微信完成手机测试通知签收，核对慢速桌面研判期间独立微信会话的可用性。用盘中授权行情检查保护性退出委托的触发时间、买一价、下一笔盘口、成交回执和冷重开账本。提交、出包及 Sprint 4A/4B 分支起点由 Antigravity 在验收后确定。


## Sprint 3A 独立验收

在安装版首页选择两个连接下的同名模型，冷启核对高亮、微信与定时任务的实际路由，再撤销云端授权确认下一轮请求被拒绝。用有授权的真实端点分别观察原生工具协议与结构化 JSON 回退、平安返回的数据和配额提示。

在 Chromium 与已绑定的个人微信上创建交易日 09:50 的只读研究任务，关闭自动盯盘，保持应用运行至触发；核对桌面记录、手机收件、账本零委托，并在安装器升级后复查任务和模型选择。提交、出包与升级实机验收由 Antigravity 负责。

## Sprint 2C 独立验收

在待验版本的「设置 → 行情来源 → 平安证券 AI Skill」中由用户自行输入 Key。检查已保存配置应显示 SH600519 对应的名称与价格；再分别验证该 Key 对七项接口的权限、日期、榜单内容及配额。用个人微信和桌面查询相同板块，核对摘要与账本；本轮验证使用本机 HTTP 微信桥和注入的平安响应。

## Sprint 2B 独立验收

1. 在平安正式提供并授权仿真环境后核对客户端版本、userdata_mini、账户权限、账户费率、备注长度和报撤单状态。断线恢复及 App 手工委托用同一时点的资金、可卖、订单和成交快照对账。
2. 用已授权的盘中行情检验买一价/跌停价来源、移动止盈高点和成交回报。估算止损依赖能按指定价退出；核验跳空、封板与 T+1 锁定下的实际可卖量。若要展示日内浮盈变动，需要上一交易日盯市基线。
3. 交由 Antigravity 验收 Chromium、个人微信和发行版。真实柜台提交、实盘人工逐单授权、账户级限额及报备另行准入。

## Sprint 0 / 1 主控验收后真机待办（基线 ccd3939）

全量后端（445/445）、全量前端（252/252）、离线 97 条评估与隔离 Chromium 桌面/390px 移动端验收均已由主控完成。以下四项仍需在真实用户机器与实盘时段独立取证（`user_paper_uat=NOT_READY`）：
- **真实云模型在线评测与授权**：配置 `DEEPSEEK_API_KEY/DEEPSEEK_BASE_URL/DEEPSEEK_MODEL` 或 `MIMO_API_KEY/MIMO_BASE_URL/MIMO_MODEL` 后执行 `eval_session_dispatcher.py`，并现场复核授权/撤权、换 Key 与联席中途撤权。
- **真实手机个人微信联调**：在个人设置页「微信联动」点击「生成绑定二维码」，验证首次联网国内镜像回退安装、手机扫码绑定、6 位短码确认/撤单/提案审批、以及桌面与微信双端同步。
- **自然盘中撮合与升级口**：在 A 股连续竞价时段验证公开五档演练（`PUBLIC_L1_PRACTICE`）限价/部分成交/T+1 与切换严格模式阻断；后续接入 MiniQMT 本地桥或商业授权 API 时对照验收。交易所发布 2027 年度休市公告后同步核对日历。
- **真实 Windows 用户目录安装**：运行本次含旧装配微信缓存排除热修的新版标准 `QuantVista-Setup-x64.exe` 覆盖原目录，核对快捷方式、已有数据无损保留与卸载注册。
- **Sprint 2 无损升级架构演进**：将用户状态（账本/自选/策略/凭据/微信绑定）与可重建运行缓存（WebView2、微信 `managed-runtime/tmp` 与 `runtime-tools`、行情快照）物理分目录（`profile/` vs `cache/`），并收敛升级排除策略为单一真源，避免后续新功能文件引发覆盖升级阻断。

## Sprint 0 / 1 主控验收（基线 ccd3939）

- **盘中模拟**。用连续竞价后的新快照验证限价、部分成交、切换严格模式和 T+1。分别记录本地桥、具备盘口授权的商业适配器、公开五档演练的来源与成交回执；商业适配器需要实际授权数据源。交易所发布 2027 年度休市公告后对照更新，当前沙盒缺缓存时采用国务院节假日安排。
- **桌面与个人微信**。在 Chromium／手机检查首启两步、1366×768 与窄屏、开发者模式恢复、真实二维码安装回退、短码撤单和提案审批。对照手机回执、桌面会话与重新打开后的账户记录。
- **云模型与发布**。以真实 DeepSeek、MiMo 核验授权和撤权、同连接更换凭据、联席中途撤权。完成全量回归、提交和打包。


## 会话调度员主控验收后待办

离线撤单正则阻塞及全量回归问题均已由主控修复并复验通过。仍待你或真机环境完成的两项独立验证：
1. 配置 `DEEPSEEK_API_KEY/DEEPSEEK_BASE_URL/DEEPSEEK_MODEL` 或 `MIMO_API_KEY/MIMO_BASE_URL/MIMO_MODEL` 后，在工作树执行：
   `.\.venv\Scripts\python.exe scripts/eval_session_dispatcher.py --provider deepseek`
   `.\.venv\Scripts\python.exe scripts/eval_session_dispatcher.py --provider mimo`
2. 在真实 Windows 用户环境使用本次标准安装包覆盖安装，核对真实手机个人微信收发、真实模型连接与自然盘中授权行情撮合。

## 会话调度员交接（历史记录）

当前发布阻塞是微信明确撤单的离线路由。委托编号可被识别，但 `_explicit_sandbox_command` 将带 `|` 的 `_CANCEL_VERB` 直接拼入完整匹配式，使编号后缀只约束最后一个动词。优先将动词包成非捕获组，沿用现有账本核对与确认卡，再单独验证 `tests/test_personal_weixin.py::test_weixin_pairing_orders_notifications_and_revoke`。另一选项是复用既有撤单解析器做同一完整命令判定并核对其离线语法。该用例已达到约定的两次修复上限，请主控选定后续处理方式。

在隔离环境为所选服务设置 `DEEPSEEK_API_KEY/DEEPSEEK_BASE_URL/DEEPSEEK_MODEL` 或 `MIMO_API_KEY/MIMO_BASE_URL/MIMO_MODEL`。从本工作树执行 `.\.venv\Scripts\python.exe scripts/eval_session_dispatcher.py --provider deepseek` 或将提供方改为 `mimo`。用各自的门槛与 P50/P95 对照离线结果。全量回归、Chromium、真实手机微信流程以及提交和构建由 Antigravity 接续。

## 2026-12-06 覆盖安装入口

本日最新[标准安装包](../../dist/20261206T072617874Z-aa91c21a-setup/QuantVista-Setup-x64.exe)修复旧装配资料被当作未装配账户的问题。退出旧安装窗口后选择原目录覆盖。真实账户升级完成以该机的安装回执为准。未来从上一发行版生成两类使用过的隔离资料，经过备份恢复核对再发布。[构建与验收说明](../../packaging/README.md)

## 2026-12-06 当前沙盒发行版

新机使用[标准安装包](../../dist/20261205T201104488Z-2aa19eb6-setup/QuantVista-Setup-x64.exe)。在第二台 Windows 和真实个人微信完成现场核对，开市后用已获模拟用途授权的行情检验自然盘口成交与冷开；平安接口按实际渠道另行联调。[隔离验收范围](../delivery/pingan-local-acceptance-followup-20261206.md)

## 当前个人使用版本

使用[长期使用修复版](../../dist/20261205T125603136Z-dd8ff9ba-setup/QuantVista-Setup-x64.exe)覆盖原安装目录。默认沙盒换机移交、真实交易日历和微信短码是后续独立事项，完成标准见[长期使用方案](LONG_TERM_UX_PLAN.md)。实际用户手机收发、真实数据及多交易日连续运行需在相应环境验收。

## 2026-12-05 验收自己的微信会话

使用[免前缀和同步修复版](../../dist/20261205T115823245Z-a008d167-setup/QuantVista-Setup-x64.exe)覆盖原安装目录。打开本地沙盒，从微信直接发送「当前自选有哪些」，在桌面首页对话区打开「个人微信会话」查看实际收发记录。如有需要模拟的多只标的，逐笔核对并确认各自的预检卡。[本版记录](CURRENT_STATE.md#2026-12-05-微信免前缀与桌面记录同步)

## 2026-12-05 在新机绑定个人微信

运行[修复版安装包](../../dist/20261205T113031517Z-ba71a146-setup/QuantVista-Setup-x64.exe)。已有安装时选择原安装目录，保留账户资料。打开首页「设置 → 配置个人微信 → 刷新登录二维码」。首次等待后台准备完成后，用手机微信扫一扫并确认登录。若出现数字验证，按手机提示在当前窗口输入。连接后发送 `/qv 看看我的自选和持仓` 并与桌面账户核对。开启通知后可核对下一条沙盒成交或复盘提醒。本人手机实收及会话过期后恢复待验。[安装说明](../delivery/README.md)

## 2026-12-05 新电脑首次安装

使用标准构建 `20261205T083746068Z-f9aa769f` 及更新后的[首次使用说明](../delivery/README.md)。默认沙盒原机升级及同机恢复已验证。全新系统仍须确认公开 Setup 的最终注册与卸载、WebView2 运行时，以及本人配置的模型服务和自然盘中自动模拟。跨机器携带旧沙盒数据尚无可恢复的迁移包，保留原机账户。[当前记录](CURRENT_STATE.md#2026-12-05-新电脑安装前验收)

## 2026-12-05 模型能力与账户会话

使用本轮构建验收模型探测及多会话。规格目录或测试响应支持的档位、模型实际加载窗口和单次预算应分开记录。用户首次打开自己的账户时可通过“记住：…”和“查看知识库”复核资料归属；账户的现金和持仓始终从当前账本读取。[本轮记录](CURRENT_STATE.md#2026-12-05-模型能力账户知识与沙盒会话)

## 2026-12-05 首页联动修复交付

使用构建 `20261205T044804377Z-676a84af` 验收本轮修复。隔离安装、已装宿主冷重开和浏览器实测已完成。生产模型连接、自然盘中行情与成交、系统中文输入法候选窗和正式用户 Setup 向导仍需在相应环境验收。[本轮结果与回执](CURRENT_STATE.md#2026-12-05-首页操作联动与输入焦点修复)

## 2026-12-05 改版后的验收边界

本轮已核对隔离安装版窗口、资金调整与冷重开。用户已取消 Figma 画布审查。正式用户的 Setup 向导、原生高 DPI 和真实输入法、模型连接、自然交易日及严格 Paper 资格按各自环境验收。历史功能缺口及每项关闭条件见[需求与交付审计](V4_REQUIREMENTS_AUDIT.md)。

## 2026-12-05 沙盒 V4 验收范围

阶段 4 使用同一 Git 提交的 QA 冻结包校验并以隔离目录覆装。复核时按 QA 目录内的 source commit、安装包 SHA-256、原生覆装与实启回执区分版本。真实用户目录中的 Inno 安装交互、真实模型的研究质量，以及上游恢复后的 5,300+ 全量目录计数仍须分别取证。

## 2026-12-04 沙盒跨页联调验收

Antigravity 在隔离 Chromium 核对设置探测后的跨页刷新、中文输入法焦点、订单草稿、候选勾选及策略行编辑。用 7 股复查 5+2 续批，用 20 股复查图表上限与沙盒完整自选。再核对实际三源联想可用性、实配模型自由口语规划、休市手动巡检和解除熔断后的半自动状态。由主控统一全量回归、提交与 QA 打包。

## 2026-12-04 本地沙盒 V4 主控验收

Antigravity 在隔离 Chromium 中核对中文三股添加与撤销、主题勾选与建策、组合仓位及公告展开、首席失败提示，以及当前模型在两个菜单中的实际档位。随后由主控执行全量回归、提交和 QA 打包。定向单测结果见同目录 `CURRENT_STATE.md`。

## 2026-12-04 本地沙盒 Stage 1 接续

- 集成时核对 `watchlist_items`、`symbol_strategies`、`action_receipts`、`eod_reviews` 状态及消费端；对话接线使用证券解析的 `RESOLVED`、`AMBIGUOUS`、`UNRESOLVED`，不得自动选取同名候选。
- 待上游稳定后重验沪深北全量在线目录与缓存时间；在同一隔离安装版分开核对已探测模型档位、自然盘中沙盒直出及盘后复盘。正式 Paper 资格、实际安装与用户验收不沿用本轮受控结果。

## 2026-12-02 行情源调度与验收

- 前端沿 `GET /api/market-data?status=1` 读四种行情用途状态。模型研究时间和原因读 `GET /api/workbench` 的 `application.research_team.limited_analysis`，策略状态读 `strategy_workspace`。账本和风控仍由同一工作台状态的 `runtime.ledger`、`application.risk_baseline` 提供。回放资格沿 `POST /api/workbench/inspect_historical_replay_qualification`（空对象请求），运行来源沿 `POST /api/workbench/backtest_status` 的 `history_source_chain` 读取。
- 现有账户日线资格绑定到单一所有者和来源修订，跨源切换需要获得同用途的第二个准入来源。分钟模拟仍卡在 `ACCOUNT_CONFIG_MINUTE_SOURCE_NOT_READY`，沿现有登记口补确认合同。新浪样本保留为行情证据。
- 复用真实单标回执。前端合并后再做一次统一安装版点验，三股、同账户五角色与同策略、自然盘中模拟成交和同策略回放分别取证。

## 2026-12-01 深夜 按 `docs/planning/PRODUCT_DIRECTION_20261201.md` 推进 M1

基线分支 `product-reset-20261201`，检查点 `c649424`，第一笔 `6e1b0b5`（CONFIG/7 账户接入五角色顾问通道）。以下按依赖顺序：

1. **实跑验证（进行中）**：全新临时 profile 上按正规序列建 CONFIG/7 账户（`qwen3-4b-local` + `http://127.0.0.1:18998/v1` + AKSHARE + `002023.SZ`），让顾问通道真跑一轮。产出在 `build/m1-advisory/`。未跑通就按 `REPORT.md` 里的 `文件:行` 修，不要靠猜。

2. **研究闸与委托闸彻底分开**。现在只做到「顾问通道可进」，`_assert_runtime_qualified()` 仍挡在调度研究任务前（`src/aq_next/paper_application.py`）。顾问通道只出观察、不出意图（`limited_analysis.py` 的 system prompt 明令 `never action/direction/intent fields`）。要出「结论 + 意图」必须另外接 `ResearchTeamRunner.run`（`src/aq_next/research/team.py:1575`，`_run_v2` 在 `:2093`，产出 `intent_actions`）。**关键约束：意图产生前不受资格回执限制，意图转订单前必须过确定性强边界**（单笔 ≤ 总资产 20%、单票 ≤ 1 手、单日笔数上限、总仓位上限、连续亏损熔断）。

3. **模型路线开放**：删掉 `PERSONAL_LOCAL_RESEARCH` 的「必须本地 Qwen」（`src/aq_next/data/personal_research_policy.py:80` 与 `:152-176`），改 `paper_runtime_resources.py` 的 `daily_approved_uses` 与 `_personal_research_dispatch_guard`（`:6116-6156`），以及 `team_runtime.py:255/263`、`paper_application.py:80/5655/5689`、`paper_daily_source_transition.py:16/316`、`paper_daily_snapshot_model_input.py:100/159`、`cninfo_disclosure_adapter.py:1299`、`workbench.py:464`。内置 8 个厂商预设。影响 src 30 文件 / tests 41 文件，分两步走：先让云端可用（保留个人模式骨架），再清理骨架。

4. **证据链**：`RoleRecord` 已有 `conclusion/evidence_refs/counter_evidence/invalidation_conditions/limitations`，`TeamRunResult` 已有 `intents`。工作是把它们渲染成用户能读的「结论 + 逐条证据 + 来源与日期」，而不是新增数据结构。

5. **角色缺口**：现成 5 个模型角色覆盖技术面、基本面、事件、反证、首席；**缺「宏观与大盘」「行业与主题」**，这两个需要新数据源，暂放 M2，需向用户明确说明。

6. **验收前置**：M1 的验收是「装好的 Windows 机器上从零到出结论 ≤90 秒、不需理解任何资格码、账本可查」。所以 M1 收尾必须重新打包并在一台干净环境验证，不能只在开发机上跑通。

## 2026-12-01 晚 从「能启动」推到「能自动跑一轮」

QA 账户已能 `ACTIVE` 启动，但 `runtime_qualification` 仍 `NOT_READY`，所以自动研究不会开始。按依赖顺序推进，不要跳步：

1. 换一个合法的模型身份。当前 QA 账户绑定的是 `qwen3.6-35b-a3b-local`，而本机只提供 `qwen3-4b-local`；声明与服务不一致，角色推理必然拿不到模型。已配置账户没有受支持的改绑路径（见 CURRENT_STATE 的 C2），所以**新建一个隔离 profile**（新目录，例如 `AstraQuant-Next-QA2`），用 `model_name=qwen3-4b-local`、`symbols=["002023.SZ"]`、同样的内建日线源装配；新账户账本 `version 0` 且无绑定，`configure_account` 才能通过。本地服务仍在 `127.0.0.1:18998`（`pid 17000`，`--alias qwen3-4b-local`，权重 Qwen3-4B Q4_K_M）。
2. 让时钟恢复可信。`clock.trusted false` 而样本年龄 30.9s 未超 60s 上限，说明是校准没通过（`calibration_generation 7`），不是过期。先只读核实 `w32tm /query /status` 与偏移，再决定是否重新校准；不要在不可信时钟上继续推进研究，否则下游全是连带失败。
3. 依次签发资格，每步用产品自己的动作并留存返回码：`PAPER_CONFIG6_ROLE_INFERENCE_NOT_QUALIFIED`（`qualify_model_inference` / `qualify_daily_scope_model_inference`，payload `{command_key, task_key}`）→ `PAPER_CONFIG6_PIT_DATA_NOT_QUALIFIED` → `PAPER_NEWS_SOURCE_NOT_READY` / `PAPER_CONFIG6_NEWS_SOURCE_RIGHTS_NOT_READY` → `PAPER_DAILY_SOURCE_RIGHTS_NOT_READY` → `PAPER_DAILY_LISTING_WAITING_OBSERVATION`。每次都要看 `runtime_qualification.reason_codes` 是否真的少了一条，而不是只看返回 200。
4. 成交面单独取证：`paper_order_capability` 要求 `PAPER_SIMULATED_INTRADAY_QUOTE`。日线账户拿不到盘中自由报价，就没有模拟成交；盘中真实链路必须走分钟/实时报价那一侧，日线路径不能用「账簿有意图」冒充「已成交」。
5. 源刷新要留足窗口。它的重试退避是 30 分钟（`next_run_at` 与 `checked_at` 差 30 分钟），300 秒的窗口很可能整段落在两次尝试之间；要么等它自己的 `next_run_at`，要么用 `research_now` 触发并保留返回。

本轮新增的两个只读入口可以直接用来核状态，不用再猜：`model_account_binding`（连接与账户绑定是否一致、能否自动运行）与既有的 `research_observation_only`（只读刷新）。

## 2026-12-01 QA 单股日线

隔离 QA 的打开期恢复绑定已用基线源码通过。不要再修 `paper_daily_source_transition.py:218`，也不要把旧 checkpoint 的 `PERSONAL_RESEARCH_POLICY_REVOKED` 当当前断点。QA 账本现在是 `version=12`、`new_enabled=false`，调度 seq 2177 `PAUSED`。只读打开的 `PAPER_DAILY_LISTING_WAITING_OBSERVATION` 不是目录挂载缺陷。个人研究准入也不检查上市目录：`src/aq_next/_paper_model_qualification.py:1318` 在 `personal_current_research=True` 时直接返回。当前第一执行门是 `src/aq_next/paper_application.py:12573` 的 `SOURCE_REFRESH_PLAN_NOT_ACTIVE`。下一处不要再次打开、恢复或抓取目录。若要继续，必须先得到恢复授权；恢复后只记录源刷新的第一个新拒绝码，不保存源配置，不创建订单。

三股分钟源不能独立取证。QA 配置没有 `minute_bar_source_provider_contract_ids`，日线合同只有腾讯。`src/aq_next/data/source_settings.py:94` 写明 TickFlow 三股查询未资格化。`src/aq_next/data/akshare_free_market_data.py:663` 在个人腾讯日线策略下排除分钟上游。不要把能取数当成可用于撮合。

同策略历史回放也不能代替本账户。`build/qa-config7-current-vintage-product-20261129T202316455Z/five-day-report.md` 用独立 100000 账户和本地 `qwen3.6-35b-a3b-local`，海特高新五日均未进入逐单风控。11-24 第五个综合角色仍 `TIMEOUT` / `TEAM_ROLE_REQUEST_INDETERMINATE`。不要改已安装日用账户。

## 2026-12-01 源码回归之后

事件投影模块 31 passed，跨日工装此前 17 passed。两者都是源码回归，不代替盘中自动模拟。已安装标准账户仍停在 reviewed Start 之前：调度文件不存在、此前只读为 `PAUSED`、现金 100000、零订单。模型门已只读核实：五角色均为小米云端 `USER_CONFIGURED_REMOTE` / `mimo-v2.6-flash`，个人自动模拟要求本机 Qwen loopback，否则 `CURRENT_VINTAGE_ROUTE_NOT_READY` 或 `PERSONAL_RESEARCH_MODEL_ROUTE_NOT_LOCAL_QWEN`。不要改已安装绑定，不要为核对启动应用或解除暂停。分钟源与历史回放已只读核对：已安装账户没有 `minute_bar_source_provider_contract_ids`，策略是 16:00 日线研究（`PAPER-DEFAULT-DAILY-POLICY@1`，标的 `600519.SH`），不是分钟撮合。五日历史报告停在第五个综合角色超时，且用的是另一套本地模型账户，不能代替本账户。日线用途授权不落在配置 JSON，运行时签发；未启动不能声称已授权。`paper.sqlite3` 只读为 `new_enabled=false`，`paper_application.py:4923` 因此在拉日线之前返回 `PAUSED`。下一处不要再重复读配置。要推进自动模拟，必须由用户本人 reviewed Start，并先把五角色改到合格的本机 Qwen loopback；在那之前不要启动应用、不要解除暂停、不要改已安装绑定。

## AQ-ONE-INSTALL-1130 打包前亲测

当前 P0 为已有开户账本、缺资料身份清单时的升级备份。需先证明可还原，再在干净 Windows 测试用户或 VM 对固定标准 AppId 做初装、升级和冷开核账。当前管理员安装及资料只读；现有 TEST 用户无登录会话、Sandbox 未启用，使用 /DIR 不能隔离当前用户卸载登记。

本关已由协调方亲测并明确允许打包。已生成唯一标准 x64 [Setup 0.1.0-rc.20261130.132227](../../dist/setup-20261130T132227854Z-0d09dbe8/QuantVista-Setup-x64.exe)。以下为打包前的历史步骤。源码和同包冻结载荷的取证分别记录在 CURRENT_STATE；当前使用的标准安装和正式 QA 保留。

当前增量只复核命名连接切换、近期个人问答上下文、从现有策略文本预览差异后保存草稿。由协调方在新隔离源码入口亲测后明确允许打包，旧包不覆盖。云端真实调用、具资格的分钟行情自然盘成交与完整历史回放仍为独立验收项。

使用全新隔离资料，从账户设置选择内置行情、暂不选股进入首页，随后配置本机模型。手动添加自选后核对日 K 与来源、单一主控回复、策略草稿预览与账本。核对实际日历和调度状态。待明确回复“允许打包”后才冻结一次，并以同一产物抽验启动和持久化；保留正在使用的安装与暂停账户。

## 当前交付与待集成 · 2026-11-30

可用包 123652 已实测向导选择/保存内置日线与模型设置键盘焦点。暂不选股起步、聊天查看/替换自选和就地预览错误提示为其后源码改动，须与下一次获准的统一发布一并集成，不将其写成已安装功能。未装配不得启动；交易范围仍须单独预览确认。实机多型号/云端调用、自动模拟与自然盘撮合另验。

## 当前交付与待核验 · 2026-11-30

当前个人审阅候选 122236。模型设置锚点可进入服务编辑器，键盘自动落在服务选择器尚未通过。下一修复只跟踪首次渲染和浏览器片段导航的焦点先后顺序。原生标准安装覆盖、用户选定云模型的实际推理、策略正式采用、合格分钟源与自然盘成交各自留待验证。已留存行情和窄窗回执可复用。

## 个人工作台 121440 交付后

115259 的首次看盘阻塞在 121440 的全新资料上已验证修复。复用本次发布时的[实际用户路径截图](../../build/final-user-flow-69d647e5/added.png)。如需进一步验证，按用户所选的供应商和型号分别确认实际推理与可用思考程度；首次配置/自选更改不会启动研究、调度或交易。覆盖安装、策略生效、五角色研究和自然盘撮合保持各自独立验收，避免重打此候选或重复拉取行情。

## 快速版交付范围 · 2026-11-30

本包首个实测缺口在 home.js 的 paperChartAccountKey：新资料未形成账户配置与装配绑定时，首页不能选择展示用日 K。下一次改动应只解除只读图表对交易装配的依赖，继续验证显示来源身份；本轮已保留安装包和现有安装。安全退出与快捷方式冷开仍待独立验证。

新机器先打开工作台或账本，需要对话时再到设置选择服务，核对该机地址、读取模型列表或手填模型 ID。用户已启用服务认证时再配置凭据。五角色研究、三股自然盘中和跨日撮合分别留待各自的真实输入与回执。

## 当前优先 · 海特高新单股研究（2026-11-30）

个人本机使用，不做商业发布许可调查，不要求再次人工确认个人用途。已核实宿主在个人模式只允许本地模型；沿用已有上游访问限制。若单股无法在正式入口消费有原始归属的研究收据，保留拒绝并推进设置，不重抓同一快照、不改标、不转云或开放撮合。

1. 使用已落盘的 11 月 30 日 19:40 快照 `6677ef7da1be1ac5d8525e6d6d477552cdb26aa2037c45d8fae29b47eb92ff5f` 核对独立的本地模型输入用途。真实刷新已通过，暂停、调度和账簿状态见 [回执](../../build/nav-qa-20261130-unique/scoped-source-refresh-spawn-safe.json)。同宿主五角色入口返回 `CURRENT_VINTAGE_SOURCE_NOT_VERIFIED`；先查采集回执和模型用途校验的先后顺序，不重复联网或用行情显示成功替代授权。
   已核实首断点：现有入口先按普通采集收据校验，再解析 LOCAL_MODEL_INPUT。19:40 的专用收据仅在刷新请求内有效；存档哈希一致，含 122 条原价和 122 条研究复权记录，但来源清单标记 RIGHTS_UNKNOWN / UNVERIFIED。下一项工程验证应在合法本地模型用途仍可核验时完成受限研究交接，旧快照不能靠重签取得权限。
2. 只有正式产品路径能核验同账户、同来源修订、字段、真实取得时间、模型输入用途及本地模型绑定后，才提交一次事后研究；保留五份同任务角色结果或首个拒绝。执行/撮合仍使用原有独立权限。原 QA 保持暂停。
3. 设置简化按 [现行摘要](CURRENT_STATE.md) 实施：现有预设和适配器、零字段免 Key 默认、按需连接字段、本地优先与单模型五角色默认。保留现有配置和历史链接，单列下次安装版验收。此项不阻塞单股，不重复做前端或打包。

## QA 首启 FileNotFoundError 诊断（2026-11-29）

- 协调者已安装当前 QA 候选；父侧报告正常快捷方式首启为 `FileNotFoundError`，实际缺失项和因果阶段尚无本地回执。旧候选静态含 WebView2Loader.dll 与 HTML 只证明归档成员存在。
- QA-only 启动诊断代码及脱敏/阶段回归已通过，结果 `31 passed in 1.29s`；诊断候选 `dist/qa-20261129T121059926Z-996b6428/` 来自 `e883a842b65e5046b8dda3e5af5d24bbdbd7b3e3`，archive-only 与 Inno 编译均通过。EXE/Setup/manifest/hook 哈希见 CURRENT_STATE。
- 下一步是使用 QA 专属 AppId/路径升级该 QA 候选，再从开始菜单 `QuantVista QA\QuantVista QA Simulation` 启动一次并读取本轮 diagnostic receipt，按实际缺失资源做最小修复。此候选目前尚未安装/启动；父侧先前报告的 `FileNotFoundError` 尚未由本轮复现。
- 继续保留现有 QA 安装身份、标准安装与资料隔离；不要关闭或检查其他旧 frozen/日常进程。此前所有 `dist/qa-*` 产物保留不删；详细旧包哈希与先前验证见 CURRENT_STATE。
## 2026-11-29 Paper 首页主控对话后续

父审查报告无账本页面 Setup 点击因 gate section 的 `aria-disabled="true"` 祖先语义超时。本轮已移除 section 属性，Setup `data-view="setup"` 保持启用，六个无账本入口按钮保留原生 disabled；CSS 没有针对该 gate class 或 aria-disabled 的阻断规则。定向组合测试只证明渲染/可访问属性，不是实际 Chromium 点击；按要求未启动应用。已配置且账本匹配时，即使首次 Start 前/Scheduler STOPPED，账户范围内的只读对话和草稿仍可用。状态变更和 provider/团队调用仍走原有后端权限及运行检查。账户隔离历史、当前直接服务器模型回执标记、现有 Strategy/Risk 审核组件入口均通过定向源码/mock 检查。本轮未发生模型/provider/network 请求。

- 视觉/交互验收仍需在授权的现有 Paper 会话中查看；本轮未点开原生 UI。不要为验收自动启动 Paper。
- 若用户之后批准策略或风险变化，须从嵌入的既有表单走服务器预览、明确本人确认和服务器最终回执；本轮没有实际提交或应用任何变更。模型输出只能生成草稿。
- 需要新五角色研究或模型调用时，另按现有团队页/设置路径和授权处理；本轮没有派发调用。旧 Home 历史若无账户标签会被隐藏，不做迁移或跨账户补标。
- `test_executable_preset_ui.mjs` 的四项基线失败已确认是陈旧表单/preview DTO/文案 fixture；更新后与 `test_strategy_approval_account_continuity.mjs` 共 22/22 通过。具体路径和断言见 CURRENT_STATE 本节。
- f8ac2e5 冻结 EXE 仍默认使用 `%LOCALAPPDATA%/AstraQuant-Next`，直接启动未传 `--profile-root`，升级备份也读取该共享根；当前不提供 QA 共存包。要实现需增加独立构建时 runtime data-root 默认，并隔离 installer identity、备份扫描和卸载策略。此次未构建、未安装、未启动任何包或 provider。

## 11-27 发布回归验收后

`0d72ef4d4e7e635b48093d071fc529a2793e48f5` 的两次隔离正向、全新进程冷重放、缺数和超时负例已通过。复核实际命令、余量和账簿见 CURRENT_STATE.md 首节及其运行目录。变化的负载下仍可能触及原时限，尤其应保留最终发布与回执的独立余量记录。两次样本支持本次定向验收，尚无生产负载稳定性证据。

旧 Setup 只待授权作隔离安装功能诊断。当前源码验收未生成新 Setup；原生安装、真实行情 Paper 和自然盘中验收仍单列。以下盘前安排为历史记录。

## 2026-11-27 盘前 · 4526197

- 跨日正向、第二进程防重、超时和缺数负例已通过。仅在相关路径改变后抽测。安装候选以本提交重建，单列 EXE/Setup 身份与 SHA。
- 安装验证需独立标准用户的普通权限交互桌面。现有测试用户 SID 尾号 1003 的口令重设待 Ran 对具体操作授权。保留旧失败账本。默认快捷方式、创建后安全退出、冷开同一账户、完整 CONFIG/7、升级卸载分别取证。
- 继续受控暂停及恢复的慢模型迟到回执测试。同包五角色、行情授权和新鲜度、策略绑定、三股白名单、留存及按时点回测仍须分层取证。
- 三股自然盘中运行须前置全部通过并由 Ran 完成既定首次 Start。免费 TickFlow 盘中套餐需要注册，项目内用途授权及实际绑定仍待核实。

### 指定股票池与实际行情前件

冻结候选的首页每次只请求当前图表的一个 `chartSymbol`（`src/aq_next/static/js/views/home.js` 的 `render` 路径）。工作台的展示缓存没有每批报价的持久首次收到时间。CONFIG/7 的账户范围校验可复用，目前已有的受权日线用途为 DAILY_PAPER_FACTS、MODEL_QUALIFICATION；固定池缺少盘中批量报价的用途授权及持久回执入口。全市场筛选器仅在 ALL_MARKET / LAYERED 路径装配。腾讯研究、iFinD 展示和历史回放各自保有原用途边界。

真实三股运行需要固定账户的 spot 来源绑定、单位及可信时钟核实，并从正常产品入口验证一批三股、部分失败不刷新其余标的、断流恢复、首次收到和修订留存。TickFlow 公开条款第 5 节允许合法的个人研究及商业使用并限制转售，免费实时档需注册。免注册入口仅提供历史日线等查询。公开 schema 中时间戳按毫秒，成交量、额的字段说明未写明股/手和币种单位。公开资料核对记录在 `build/preopen-tickflow-public-terms-20261127.json`，账户绑定仍待验证。

### 暂停和恢复

`c5ffd4dd128559452c0d01e078c00ecdba0c42ed` 只改 PAUSE 测试工装。五个合成角色完成后，账簿在 PAUSE ticket 安装后拒绝旧 BUY，返回 AUTO_RESEARCH_SUPERSEDED，订单为零。11.280 秒、退出 0；见 `build/b-pause-paperapp-ticket-forward-20261127-9030f825/analysis.json`。扩展场景在合法 RESUME 前置检查返回 PAPER_APPLICATION_NOT_READY。相同装配的独立短探测显示模型能力、真实数据、模拟撮合和策略四项未就绪，时钟可信、host recovery 已验证。结果在 `build/b-pause-resume-native-readiness-20261127-31c086b96bc9498987ad74f3e7f7a64f/result.json`。在可合法恢复的独立账户补验恢复后才返回的慢回执。

## 23:53 新的定位边界

从 D 日确认的 `coordinator.confirm_current` 入手。现有局部记录给出 131.562 秒，先按同步调用实例归属重复的作用域与调度读取，再决定最小改动。保留命令、授权、租约和账簿重新核对。此前能进入次日的记录仍止于 QFQ 发请求前检查；两类失败分别关闭。

## 23:46 接续入口

- 从 `build/AQ-RAN-2330-checkpoint.json` 和后续局部测点定位 D 日确认边界。保留已失败命令、预览时限与原账簿；D+1 继续要求 RAW、QFQ、Snapshot、一次成交、现金持仓及新进程防重。
- 真实安装前件为 `build/c714/dist/setup-714e921/QuantVista-Setup-x64.exe`。升级目标及独立新装使用 `build/rc-d921a66/dist/setup-d921a66/QuantVista-Setup-x64.exe`。专用验收对话目前要求 Ran 在该对话直接确认可创建临时标准用户，获准后按原安装/冷开/升级取证。源代码隔离冷读证据见 `build/cold-reopen-source-controlled-20261126-redacted.json`。
- 三股仍为 002023.SZ、601899.SH、603992.SH。保留已批准策略和账户隔离；实际授权、风险与时钟等条件全部核实后再经同包运行。盘中同批报价、断流、暂停与恢复、事件预算、首次收到时间留存和自然交易时段观察分别取证。

从 CURRENT_STATE.md 和 ../planning/PAPER_REFACTOR_ACCEPTANCE.md 核对证据。独立工作副本位于 D:\AstraQuant-paper-handoff-20261125。

- 正向冷启动仍卡在原 120 秒内。最近测得 acquisition 入口到首次 provider callback 34.602 秒、RAW 准入/预留 23.688 秒、wire 前检查 23.586 秒、响应投影 0.0022 秒、响应校验段 23.086 秒、provider guard 退出 0.016 秒；完整段含清理 128.960 秒，仍有 wrapper 部分未分段。结合 cold-sampled-stacks.txt，继续给发布/清理边界补不改方法身份的计时；只在找到保持原检查的具体改法后，单独复跑 D+1 成交一次和新进程重放。不得延长预算或用 stack 样本数代替耗时。
- 核对 Edge 受控测试切换 Paper 后的实际 URL 和页面状态，区分测试期望与产品导航。
- 用独立账户获准的日线来源和模型服务完成 CONFIG/7 预览、保存、退出重开。保留已批准策略及风险参数；验证三股白名单、模拟路由和急停后才启动。不要读取现用资料或复制凭据。

## 11 月 26 日 21:30 当前顺序

1. D+1 实施保留所有失败账户和现有业务、外层时限。21:29 的确认在 D 日预览过期；核对预览到确认的实际耗时及账簿是否变化。20:56 的 QFQ 发请求前校验有独立测量，只有新证据或相关状态改变才复跑。通过 RAW、QFQ、Snapshot 后验证唯一成交、预留释放、现金持仓、再次重开及负路径。
2. 安装冷开实施用独立新资料确认默认选址和真实 stage；下一冻结候选交专门安装验收对话。保留开关前后账户关联、HTTP 状态、有效数据根、账簿身份和实际 JS 版本。在同包验 CONFIG/7、本地模型路径和安装生命周期。
3. 历史回测实施核对已有缓存和历史收据按首次收到时刻、修订版本可见。三股行情留存、盘中暂停后迟到响应、五角色、同包真实历史 Paper 均需各自证据。下一自然交易时段单列，真实收盘后读取不填作盘中运行。

最新续做点（基线 a654a0c）：从 _current_rights_unscoped → revalidate_qualification_source_rights 内部继续区分绑定重建、授权和嵌套调用的进入/返回，保留原方法身份、终止时最后标记和原时限。有新的内部测点才复跑。CONFIG/7 原生保存重开仍需独立账户可用的已授权日线来源和零额外费用模型配置。

Windows 已实测独立新装辅助入口及其 EXE 启动；复核标准构建制品用 CURRENT_STATE 的精确 build_id。完整升级阻塞在 PRE_UPGRADE_BACKUP / PROFILE_BACKUP_RESTORE_ATTEMPT_PROFILE_UNVERIFIED。保留旧目标、候选和回执，从原 profile 备份归属校验定位；在具备独立 Windows 用户/虚拟机时补完整 Inno 向导、新装、升级和卸载。项目快照还缺三项声明测试所引用的 spec，GitCommit 模式的 release_manifest_sha256 与 Setup 输入要求不一致。

RAW 当前硬阻塞：分段版没有取得可归属的 D+1 流；最后一次实际止于 D 日确认异常且簿中已受理预留。先用原异常和隔离账簿分别核实同一命令返回路径与持久化路径，禁止重新提交该命令。后续启动新冷链前，应以短的超时子进程核对父层完整留据（退出后先存证、再解析），避免仅为输出格式错误重复整条场景。保持 120/180 秒和全部授权/账簿检查。

## 2026-11-29 晚 · 单标联调续接

从已配置、已装配、已绑定策略且暂停的 QA 账户接续。当前 EFINANCE 的真实报价回执已取得。先查该来源修订与 002023.SZ 原始日线对应的正式 Paper 用途及本机宿主授权登记，复查 daily.source.use。同步核对可信时钟有效期、角色资格、PIT 及新闻依赖。批准资料未落实时保留准备接口返回的 PAPER_DAILY_SOURCE_RIGHTS_NOT_READY。成交验收仍待通过原策略、风控、撮合路径后核对订单及账本。

2026-11-30 补记：窗口模式下的 AKShare 进度输出修复已在源码入口验证；等后端完成后，在统一候选安装版复核。EFINANCE 权利范围需对照实际授权，已向 Ran 询问登记或替代供应商。独立的 10 项确定性撮合与重开用例已有本轮结果。当前 QA 仍需正式来源资格及有效时钟样本。

2026-11-30 数据源调查更新：历史日线候选优先 TickFlow 免费服务，先沿回放 provider → 按来源和复权区分的缓存 → 原策略/撮合接入。在接纳 provider_id 前核对单位、时间戳、来源及覆盖缺口，并保持真实获取时间；回测结果按日线近似口径展示。盘中自动模拟另核对带凭据报价的权限、新鲜度和时段。当前具体回放拒绝见 CURRENT_STATE 最新段。

2026-11-30 Ran 确认当前版本历史回测与正式 QA 分开。历史报告单列实际获取时间、真实策略及模型调用状态、风控和撮合实际到达的位置。正式 QA 保留决策前可见性，核验目标仍是同一账户真实入参、自然委托与账本；首个来源用途缺口见 CURRENT_STATE。

当前版本回放已实际跑完单股五日，角色级记录与两份账本已核对。下一业务入口是补足可验证的财务、权益事件、持仓状态和公告证据，提供时间口径及 OHLCV 均满足产品要求的分钟数据；正式 QA 仍需满足已绑定来源的用途登记后重新准备。后续验证优先复跑首个失败入口。

免费来源续接：先查现有 EFINANCE 账户能否取得用途明确且决策前留存的行情。新来源需先单股验证覆盖、时标、价格口径和用途。KLineAPI 有免费 min1 接口，需用户在供应商处注册取得本地 Key；实名/邮箱、上游用途证明、产品接入与是否能替换当前不可变来源绑定分别核实。BaoStock 三季财务和巨潮公告取证可在隔离研究目录做交叉核对。

## 2026-11-30 腾讯个人模式已在同一 QA 账户启用

旧 EFINANCE 用途登记属于先前严格路径。当前 QA 已按用户选择绑定腾讯个人日线，完成暂停换源、同键重放与修正版冷读。下一处实际拒绝来自暂停单股研究 POST /api/workbench/research_observation_only，原始 reason_code 为 DAILY_OBSERVATION_VERIFIED_LOCAL_MODEL_REQUIRED；核对原模型授权与请求时的路由验证。定时策略按 16:00 日线触发。正式模拟需任务当时留存的数据、策略与风控回执；历史回放继续使用单独证据目录。

用户已确认解除暂停。单股日线策略已启动，修复后的源码宿主工作线程已实际推进至 2026-11-30 16:00 的调度槽位。后续核对该时点的逐任务资格、研究、风控和订单；若自然产生意图，按下一交易日的完整日线和账本核对。当前自动采集回执列 EQUITY_EVIDENCE_MISSING，暂停研究专用入口另需 VERIFIED_LOCAL_PROCESS；详见 CURRENT_STATE 末段及 build/qa-paused-source-switch-20261129T174601917Z/。

11/30 凌晨更新：已有海特高新 11/23–27 每天 240 根历史分钟数据和三股盘前报价实测，见 CURRENT_STATE 最新证据。正式单股任务优先核对当轮能否取得 11/30 的截止安全快照。分钟回放仍需明确供应商时间标签和行情适用范围；权益事件缺项可进入受限研究，是否影响具体意图依据当轮回执判断。
正式个人模拟下次查 11/30 16:00 当次调度的原时钟、当日行情、研究、交易意图及账本回执。现有五日事后回测使用 CONFIG/4；同策略历史核验请从 build/qa-bound-backtest-verification-20261129T183315146Z/report.md 所列 CONFIG/7 原始拒绝和 D+1 语义续接。财报净利润已有原件交叉核对，权益公告须记录实际收到时间和覆盖范围。
11/30 盘前已完成海特高新 D+1 隔离控制成交、真实逐单风险校验及新命令号的重复事件测试。正式账户以源码宿主恢复至 v9，下一次自然决策仍是当日 16:00；当次核对市场日、研究和风控，若有合格委托再查 D+1。主控账户绑定已在同一 QA 获得实际 Qwen 回复，订单总数以账本或包含该字段的新版本摘要核对。详见 CURRENT_STATE 最后一节。

三股隔离账户在旧版 CONFIG/3 的准备/启动曾使用与已保存个人模式不符的新浪分钟源。复核位置为 paper_runtime_resources.py 的 _paper_provider_factories 和 build/qa-three-intraday-preflight-20261129T192400656Z/。盘中三股验收仍需验证允许使用的真实盘中来源、当次时间与执行资格、实际策略和逐单回执。正式单股继续按其原计划 16:00 核对。

03:37 已在同一三股隔离账户核实修复后的 prepare 明确拒绝新浪分钟适配器。下一次盘中验证需要实际允许个人模拟的分钟源及对应能力；单股腾讯日线路径依其现有批准配置。初始化回执现可在正式账本上只读核对初始余额及原始版本。

历史事后研究可直接复用 build/qa-current-vintage-daily-20261129T184503091Z/retained-response-fields.json 列出的五份含响应正文快照。真实知识截点为 11/30 03:14:35，三份原响应与各日研究序列分开保存。隔离账户已有原生收盘净值报告，后续关注当前版本研究能否通过同策略入口实际派发，以及正式单股 16:00 的当轮结果。

11/27 单日已通过同宿主来源认证、真实接收时间及本地模型字段准入。若继续实现 CONFIG/7 事后研究，需要原研究宿主为明确的历史市场日和实际知识截点签发独立研究任务，复用同策略五角色、原路由和每次派发验证，仅在独立回测账户记账。直接调用 research_snapshot 得到 PERSONAL_RESEARCH_CONTROL_CHANGED，详见 build/qa-config7-retained-research-20261129T195936962Z/same-owner-fields-final.json。

11/30 04:30 已通过独立 CONFIG/7 历史研究入口到达原市场分析角色。首个模型请求报 REQUEST_TIMEOUT_BUDGET_EXHAUSTED。检查调用前验证和实际传输各自耗时，修复后在相同窗口核对市场日、角色回复与资金。正式账本 v9、16:00 自然槽位另见 CURRENT_STATE；三股分钟仍缺可核实的盘中交易时标与用途。

11/30 05:04 已取得同策略历史五日的真实角色回执，逐日原始价格已核对。最新目标运行的反方请求已送入回环 llama-server，原业务错误 TEAM_ROLE_REQUEST_INDETERMINATE，路由 TIMEOUT。新证据见 CURRENT_STATE 最新段及 server-timing-correlation.json；若优化，按已测的预算预留到发送 8.533 秒和发送到超时 16.721 秒分别定位，不重复运行整组旧请求。正式 QA 的 16:00 自然任务仍需以当轮快照、意图、风控和账本验收。三股分钟用途、盘中时间与竞价归属仍需实证。

11/30 05:42 从原宿主 GET /api/workbench 读回正式单股 ACTIVE / RUNNING，账本 v9，现金与可用资金均为 100000.00，零单零仓。原件见 build/qa-home-bound-runtime-20261129T191019879Z/formal-state-during-wire-retest.json。当日 16:00 应核对当轮策略、风险结果和账本。若自然产生委托，按现有日线成交规则核对次一交易日证据。原始角色用时、证据短引用的实测和候选分钟源记录见 CURRENT_STATE 的 05:40 段。

06:13 历史回放的首个断点已移至第五个综合角色。入口为 POST /api/workbench/current_vintage_research，出站 POST /v1/chat/completions，路由 TIMEOUT。原请求时限内还需完成剩余解码、接收和记录；盘前重启共用 Qwen 做同权重 GPU 层数测试已向用户询问。正式单股按 16:00 运行。五日历史报告见 build/qa-config7-current-vintage-product-20261129T202316455Z/five-day-report.md。

另有一笔独立控制卖单在 profile-final/paper.sqlite3 中等待 11/30 目标日完整日线。取得可核验的目标日成交证据后再按原委托及确认键核对卖出费用和盈亏。正式账户首个 16:00 策略槽位和受控卖单位于不同账本。来源、控制时钟和成交前余额见 CURRENT_STATE 的盘前卖出段。

## 2026-11-30 午间并行收拢

唯一产品开发基线为 `C:\Users\Administrator\AstraQuant-route-b-P0-0c130d97` 的 `paper-refactor`，开始收拢时 HEAD 为 `e883a84`，含尚未统一冻结的工作区改动。只在该处开发，不从 D 盘旧仓打包。D 盘移交仓 `a1a4ff9` 已在基线历史上；13 个旧工作区为分离 HEAD。两个独有提交 `0f43d03`、`d921a66` 的业务改动已在现版逐文件对照为相同或已继续演进，勿整提交重复合并。旧移交仓主工作区有一项未跟踪桌面测试，原导出仓与其分离工作区均有未合并改动；保留原件，按相关性逐项迁移，未经核实不删除。

QA 首页采用左侧 K 线、右侧研究主控和研究依据；下一计划与已运行分开，日线未到时间返回明确提示，保留原控制与账户边界。首页对话在派发模型之前持久绑定原账户，结果等待不会误判为跨账户，重复请求不重调模型。未替换运行中的安装版。正式单股 16:00 先用同轮回执定位首断点；三股分钟源仍未取得可用于本地撮合的资格证据。等后端闭环后再冻结单一 Windows 安装版进行点击与真实运行验收。

## 2026-11-30 收拢后保留与迁移

保留 D:/AstraQuant-paper-handoff-20261125 的未跟踪 tests/test_desktop_safe_exit_additional_paths.py，先比对现版退出路径及缺失覆盖再决定迁入。其 13 个分离工作区、忽略的 build/ 回执与候选、环境及账户资料保留原地。0f43d03 和 d921a66 不再整提交合并。
D 盘原导出仓 _new-machine/src（main@6928b0c）独有变更按主题检查：BaoStock 财务与 CNInfo 披露来源及测试；模型预算/选路、团队容量与运行时；备份调度及不可写状态测试。未跟踪 openspec、交接文档、技能、探针与后台宿主资料保持原样；不要批量拷贝到账户或开发基线。原导出仓分离工作区也保留。完成逐文件差异与用途核对后才冻结 C 盘基线，再单独决定候选与安装验收。

## 2026-11-30 标准安装版收口

核对修复后的标准候选从冻结 EXE 冷开可读同一条模型回复，随后在不占用既有标准/QA 登记的独立 Windows 会话实装同一 Setup，经安装快捷方式冷开。正式盘中三股仍需有明确撮合资格的来源；已有真实历史显示、受控成交和隔离重启防重证据分开保留。

下一统一交付包纳入三入口导航。打包后从安装快捷方式点工作台→账本→设置并核对既有书签；本次前端回执来自隔离源码入口。当前已装标准版本实际升级结果见 CURRENT_STATE 的 2026-11-30 导航条目。
