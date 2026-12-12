# QuantVista v4.0.3 当前状态

2026-12-12 · `qa/local-sandbox-paper-9e16405` · 源码基线 `309fbd8a2d8a60cfd02cb3296fc5f7c4409e4679`

**L1–L3 已通过，用户验收 NOT_READY**。以下汇总发布核验记录。公开快照会排除部分历史测试与样本，详见[快照索引](../../RELEASE-INDEX.json)。

## 系统如何处理一次请求

1. 桌面保留终端页面与脚本，React 19 + TypeScript 工作台由 Vite 构建为本地静态资源。小白护航视图和专业工作台共享业务能力，图表使用 TradingView Lightweight Charts 与 ECharts。
2. 个人微信和桌面共用模拟盘工具链。统一记忆按账户延续上下文，只读查询可直接返回。多 Agent 研究通过 `DISP` 异步派发，用户可按任务号查进度。量化工具箱和策略预设提供分析依据。
3. 调度支持只读研判、提案待确认、冷静期后自动模拟、推送后立即自动模拟。后两档需显式授权。盘中异动可触发提醒。微信支持短句追问、自选自主分配、冷却期应急拦截、单气泡去重和分段顺序投递。
4. 模拟写入必须经过确定性风控。研究结果、提案、委托、成交回执和账本分别核对。模型或行情等待不得阻塞已有订单与风控。

## L1 四轨审查与修复

结合阿里 `open-code-review`（`ocr delegate preview/rule`）完成三轮审查。四轨均由 `gpt-6.3-astra` 按 `high → medium → low` 审查，第 3 轮每轨均为 **PASS（0 P0 / 0 P1 / 0 P2）**。

1. 核心架构、升级、量化雷达与安全退出。
2. 50 个注册工具的完整调用链、多 Agent 运行时与记忆脱敏。
3. 极端对抗场景、极短口语、全角与负数量、定时任务与微信分段。
4. 前端全操作流程、阿里 TS/React 规则、Apple 设计语言与 Pointer 拖拽式 Bento 布局。

Wave A–D 与第 2 轮合计修复 **3 项 P0、26 项 P1、15 项 P2**：

- **架构与风控**：风控库 `preassembly` 覆装白名单、WAL/GC 强引用与安全退出、过期/ST 雷达与策略交集校验、个股及全自动授权原句绑定与熔断保护、`set_auto_trade` 原子提交、自带 `bars` 证据隔离。
- **工具与微信**：单轮按有效参数保证写入幂等，因子归档超时终止，配置确认原子撤销并返回回执；各数量入口拦截 Unicode/NFKC 与零宽字符异常，定时任务落实科创板 200 股规则及同标的仓位隔离，超长微信分段按序出队。
- **界面与布局**：采用 Apple macOS Sonoma / iOS 18 视觉体系，浅色 `#F5F5F7`、深色 `#0B0B0F`，磨砂吸顶导航、分段控制器、首屏输入盒完整可见。支持 Pointer 拖拽交换、32%–68% 实时调宽、半宽/通栏切换及布局持久化恢复。
- **操作流程**：补齐首次冷启动启用模拟账户引导、只读历史会话隔离、规则及全自动/撤销确认卡、选股版本防异步覆盖、急停并行发送与恢复补偿核对。V4 TS/TSX 阿里规则 0 违规。

## L2 受控测试与界面验证

- Python 29 套汇总 **684/684 (+13 subtests) passed, 0 failed**，非修复后全量重跑。首跑 683 项通过，针对「给你1万股帮我买全部自选」冲突修复 2 行后，复跑 `test_sandbox_price_rule_execution_v5.py` 和 `test_personal_weixin.py`，**136/136 passed**。仅排除既有未触碰用例 `test_filled_rule_budget_uses_actual_notional_plus_real_fees`。
- Node UI 3 套 **13/13 passed**；TypeScript 严格检查 `tsc=0`；Vite 离线构建 11/11 逐字节一致；真机隔离服务 + Headless Edge（1440×900）：`0 consoleErrors, 0 httpErrors`。

## L3 制品与隔离升级

| 制品字段 | 值 |
| --- | --- |
| Windows x64 安装包 | `QuantVista-v4.0.3-20261212T123930404Z-e46c104a-Setup-x64.exe` |
| 字节数 | 89422063 |
| SHA256 | `ef3d27b239e80884cb1cf2df1e78312be4ee1f1c23b428ec48b5aceb9e16c5bc` |
| 便携版构建 ID | `20261212T123930404Z-e46c104a` |
| SOURCE_MANIFEST_SHA256 | `d668223a788aec8497705ae0523c98a13e196ed05b4319ca65d72c45796f9711` |

便携版程序 SHA256 为 `95ce35a3d4c10a2df540dacbd02e3d85f16b67115821e7e47c15418d89c6752d`。569/569 个文件匹配，`ARTIFACT_SOURCE_MATCH=PASS`。

`used_profile_upgrade` 从 v4.0.2（`20261212T075434583Z-73aec6e6`）升级至 v4.0.3，`sandbox`（5 文件）与 `assembled`（12 文件）均 PASSED。

## 尚待验收

L4 Windows 覆装与冷开、L5 近期真实行情回放和盘中自动模拟、L6 真手机微信自然运行均未验证。见[下一步](NEXT_STEPS.md)。

仅模拟盘，`broker_enabled=False`、`live_enabled=False`、`BROKER_LOCKED`。保留来源、新鲜度、资金、持仓、防重与持久化检查。禁止接入真实委托，不做历史多区间 PIT 回测优化。
