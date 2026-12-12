# QuantVista v4.0.3

QuantVista 是面向个人的 AI 量化研究团队机器人，运行在 Windows 本地模拟盘安全沙箱中。可以从一条自选股问题开始，查看行情依据、跟踪研究任务，再决定是否确认模拟提案。

**验收状态**　L1–L3 已通过，L4–L6 待验收（`UAT=NOT_READY`）。详见[发布说明](RELEASE-NOTES-20261212.md)与[快照索引](RELEASE-INDEX.json)。

## 从研究到模拟执行

- **双层前端**　保留原有终端页面与脚本，V4 离线工作台采用 React 19、TypeScript 和 Vite。Apple 设计语言提供浅色与深色主题，默认小白护航视图，可一键切换专业工作台。用 Pointer 事件直接拖拽交换 Bento 面板，实时调节 32%–68% 分栏，布局可保存恢复。图表使用 TradingView Lightweight Charts 和 ECharts。
- **研究团队**　统一记忆层延续账户上下文。`DISP` 异步派发研究任务，可按任务号查询进度。50 个已注册模拟盘工具串起查询、量化工具箱、策略预设、提案、风控、模拟执行和回执。
- **定时与提醒**　支持盘中异动提醒。定时任务分为仅研判、提案待确认、预告并经过冷静期后自动模拟、推送后立即自动模拟四档。后两档需要明确授权。
- **个人微信**　支持简短指令和多轮追问，例如“看看自选”“第二只呢”。可指定自选范围让系统自主分配预算，在冷却期应急拦截。回复按单气泡去重，长消息分段按序投递。

仅模拟盘。`broker_enabled=False`、`live_enabled=False`，真实券商入口保持 `BROKER_LOCKED`。行情来源、时效或使用资格缺失时保留未知或明确失败。模型不能绕过资金、持仓、订单、暂停和账本一致性检查。不做旧时点 PIT 重建或历史多区间回测优化。

## 本地开发

在仓库根目录打开 PowerShell，准备 Python 3.11+（示例用 3.13）及 Node.js 22.12+ 和 npm。使用独立开发目录，避免复用已有账户。离线指前端资源随应用提供，安装依赖、获取行情或调用远程模型可能需要网络。

```powershell
py -3.13 -m venv .venv
./.venv/Scripts/python.exe -m pip install -e ".[dev,market-data,tradingagents]"
npm --prefix frontend ci
npm --prefix frontend run build
./run-ui.ps1 -Profile ./build/paper-dev-isolated/profile -Port 0
```

前端构建会更新 `src/aq_next/static/assets/v4/`。仅检查类型或运行定向测试时，可在另一终端执行以下命令。

```powershell
npm --prefix frontend run typecheck
./.venv/Scripts/python.exe -m pytest -q tests/test_p02a_agent_task_dispatch.py tests/test_p02b_quant_toolkit.py
node --test tests/test_w3b_v3_ui_shell.mjs
```

公开快照排除了部分历史测试与样本。上述命令用于开发自检，发布统计来自完整工作区的核验记录。

## 目录与文档

| 路径 | 用途 |
| --- | --- |
| [src/aq_next](src/aq_next/) | Python 服务、研究、调度、模拟账本与静态终端 |
| [frontend](frontend/) | V4 工作台源码与构建配置 |
| [tests](tests/) | Python 与 Node 测试 |
| [packaging](packaging/) | Windows 打包脚本与发布源清单 |
| [核心目标与六项决议](docs/planning/CORE_GOALS_AND_ALIGNMENT_20261211.md) | 产品范围与架构取舍 |
| [当前状态](docs/handoff/CURRENT_STATE.md) · [下一步](docs/handoff/NEXT_STEPS.md) | 制品证据与验收清单 |

## v4.0.3 验证记录

- **L1 通过**　阿里 `open-code-review` 与 GPT-6.3-Astra 联合审查，四轨各三轮（high → medium → low）。末轮 **4/4 PASS**，P0、P1、P2 均为 0。
- **L2 通过**　Python 29 套汇总 **684/684 + 13 subtests**。首跑通过 683 项，修复全量自选的万股数量冲突后，定向复跑两套，136/136 通过。汇总未重复计数，修复后未全量重跑，排除既有用例 `test_filled_rule_budget_uses_actual_notional_plus_real_fees`。 Node UI 13/13，TypeScript 严格检查 0 error，Vite 11/11 个离线文件逐字节一致。Live Edge（隔离服务、无头浏览器、1440×900）0 console error、0 HTTP error。
- **L3 通过**　569/569 个发布源文件与构建清单匹配。v4.0.2 → v4.0.3 隔离升级门禁 PASS，覆盖 `sandbox`（5 文件）和 `assembled`（12 文件）。
- **L4 待验收**　Windows 安装版覆装、安全退出与冷开。
- **L5 待验收**　近期真实行情回放与盘中自动模拟分别取证。
- **L6 待验收**　真手机微信与用户自然运行。
