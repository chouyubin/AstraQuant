# AstraQuant Next

当前源码根是包含本文件、`pyproject.toml` 与 `src/aq_next` 的目录，不沿用旧机绝对路径。新机接续从 [START_HERE](docs/handoff/START_HERE.md) 开始；当前状态、模型协作、阶段计划和用户决定均由该入口定位。旧迁移/云端报告只作对应版本历史，不能替代 Windows 安装和原生旅程。

当前文档基线：AQN-PAPER-REQ/2026-10-18，加 2026-11-05 已确认的 D-001..019 决定（D-010实际实例待配置）。目标是 Windows 本地、可回溯的沪深京 A 股现金模拟终端；本次采用 1d、研究后最早下一交易日开盘价的保守模拟，先交付合法新建独立账户。当前代码实现进行中，最终技术/用户验收未执行；原账户 V8 迁移单独未完成。

## 需求与实施入口

[完整需求](docs/product/PRD.md)定义 REQ-01..34；[阶段计划](docs/planning/ROADMAP.md)按 M0–M5 推进并继承 R1–R5 范围；[当前进度](docs/handoff/CURRENT_STATE.md)与[任务分工](docs/development/ACTIVE_IMPLEMENTATION.md)记录实现；[验收标准](docs/verification/ACCEPTANCE.md)和[验收矩阵](docs/verification/AUTONOMOUS_PAPER_MATRIX.md)定义完成。全部文档见[索引](docs/README.md)。

首版四板、风险排除、全市场分层/自选池、多日持仓、实际五角色、本人批准、后台运行、一致备份与永久记录等要求继续保留。日线新模式的费用、冻结/预留、参与比例/共享容量、部分成交、T+1、风控和恢复沿原要求；旧分钟订单保留原合同。以上是目标，尚未全部实现和最终验收。

模型给有证据/版本/期限的意图或目标权重，原确定性Risk/PreTrade/Coordinator/Ledger决定账户、数量、资金和成交。普通MODEL累计预算及调用限额取消，保留实际用量和服务限流/授权/超时/并发/容量。Broker/Live/真实提交关闭。

## 当前源码UI入口

在当前源码根的 PowerShell 中，显式指定仅用于开发的独立 profile，控制台返回本地地址：

```powershell
./run-ui.ps1 -Profile ./build/paper-dev-isolated/profile -Port 0
```

开发脚本使用项目 `.venv`。示例目录是独立开发资料，须确认未用于原账户；不复制身份、不重置已有目录。独立交付账户已按产品流程创建，原生启动脚本及明确数据根见[新机操作准备](docs/verification/USER_PAPER_OPERATIONS.md#新机日线操作准备2026-11-05)；该入口尚未完成本轮原生验收，不能把开发目录或旧安装包当成已验收交付。

工程页面当前可配置模型/数据、初始化及装配账户、绑定固定执行策略、运行/暂停/停止、查看行情/账本及已有研究/草稿记录。当前ALL_MARKET默认仍有单模型/团队接缝缺口；可执行预设、真实五角色、完整新闻历史、分钟partial、关闭窗口继续后台、备份迁移等按规划待补，不把草稿或连接测试当运行资格。

数据/模型不足显示原因。源码 UI 可运行不等于当前 EXE 包含该工作树。当前日线时序以 D-006/007 为准，不沿用旧 10:00/14:00、有限 MODEL 预算或自然五天等待要求。

## 工程检查与旧演示

```powershell
$env:PYTHONPATH = "$PWD\src"
python -m pytest -o addopts='' -q
```

检查选择须适合实际差异，文档更新只做文档检查。旧LocalReplayProvider、CLI Paper/Shadow和受控validation-session只用于明确隔离的工程演示；它们不能替代实际五角色/历史闭环与安装旅程。SQLite权威账本、任务、会话及配置恢复以当前源码为准，不把早期JSON demo存储描述当现行账户格式。

## Windows交付

复用现有冻结/构建/安装工具，GitCommit模式仅包含提交；已审查的工作树验证显式采用Workspace模式并核对发布源声明：

```powershell
./packaging/build_windows.ps1 -SourceMode Workspace
```

具体依赖、源身份/许可、制品校验、独立安装目录和profile见[packaging说明](packaging/README.md)。构建或ARTIFACT_SOURCE_MATCH通过只证明对应范围，不证明实际模型、后台、干净机器或用户验收。

正式验收允许真实历史PIT数据和实际五角色重新推理的Paper买入/T+1卖出/费用/PnL闭环，不等待五个自然交易日；报告保持REPLAY，还需当前安装原生用户旅程和同账户交易后恢复。收益为正不是门槛，HOLD不等交易闭环。
