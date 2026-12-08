# QuantVista 对话与交付总结（截至 2026-12-06）

> 这份总结把历史需求、转述数字、已留存验收、隔离实机报告、本地未测改动和仅提案分开记录。历史对话来自 `C:\Users\Administrator\Downloads\conversation_timeline_after_2000.md`；产品状态以本工作树交接文档及发包回执为准。此总结不表示真机、券商或用户账户验收通过。

## 当前状态

- 当前工作范围是 `C:\Users\Administrator\aq-wt\route-a-contracts-d307d00`。截至本总结，最近的产品问题是个人微信自然语言查询误走 `TOPIC` 路由，并在没有有效候选时要求用户重新输入证券代码。
- 工作树已有四文件窄改：`src/aq_next/sandbox_chat_router.py`、`src/aq_next/personal_weixin.py`、`tests/test_local_sandbox_paper.py`、`tests/test_personal_weixin.py`。用户已叫停继续实施；这些改动**没有运行定向测试、没有构建新包，也没有新的发布验收回执**。
- 最新留存候选包为 `20261206T072617874Z-aa91c21a`，主要处理旧 Paper、沙盒和个人微信共用资料目录时的覆盖升级布局问题。它的隔离升级回执通过，但 `source_freshness=NOT_CHECKED`、`user_paper_uat=NOT_READY`，不能据此宣称用户安装或验收完成。
- 本轮仅整理文档；没有运行测试、构建、安装、覆盖用户账户或访问真实 `LOCALAPPDATA`。

## 历史需求

### 界面与模型配置

历史需求包括：以参考图重整首页为双栏仪表盘并增加总览，其他页面保持一致的设计和操作；切换页签、刷新和异步返回时保留输入焦点、草稿与选择；统一自选、图表、研究和策略的联动；一键启用本地模拟。

模型设置需要支持国内、海外和本地服务，并可逐角色选择模型。思考深度和上下文长度应按服务真实探测结果显示，例如 `low/high/max/ultra`、256K/1M；未知或不支持的能力不能伪造，也不能把规格上限说成当前实例实际加载的上下文。

### 自然语言、研究与长期使用

用户要求对话覆盖关注/加自选、自然语言选股、复合动作与策略、按金额调整资金、跨对话记忆、创建和恢复会话、长期使用及问答；要覆盖不同说法、动作顺序、否定、条件、指代和多股票组合，不局限于少数固定标的。管理指令、研究请求和交易请求需区分；不明确的标的或数量应澄清，模拟下单应显示逐票确认及后续状态，必要时支持预约到开市后执行。

### 个人微信与交易边界

个人微信/OpenClaw 需求包括绑定和二维码流程、前置配置尽可能静默、绑定后支持无前缀中文、权限与撤销边界，以及微信端和桌面端查看同一会话与回执。

所有当前交易范围均为本地仿真。平安证券未来接入渠道仍待用户选定并确认权限、接口、回报和对账方式；历史记录没有真实券商下单或真实账户验收。

## 历史数字与口径

这些数字来自不同时间、不同测试集合，不能相加或当作同一个发布门禁：

- 阶段 1 的 `54/54` 是用户转述的结果；本次未重跑。
- 后续交付转述曾报告改动 `23` 个文件、后端 `66` 项、前端 `25` 项通过；这属于当时交付回报，不等于当前四文件窄改已验证。
- 历史对话还出现过 V4 中间回报 `42` 后端/`14` 前端，以及助手汇总的 `85+74=159`、`102+124=226`。这些分别属于不同轮次与范围，不能替代当前发布回执。
- 2026-12-06 的沙盒复审随附另一组口径：历史定向组首轮 `104` 项中 `79` 通过、`25` 失败，随后这 `25` 项按修复入口分别复验通过；回归轮次 `12+5+14` 项通过。账本、微信桥、前端、账户迁移、桌面角色/会话和行情规则等还有单独集合，文档明确它们有重叠，不能累加成一个总通过数。
- 复审附带的原始失败记录针对更早的 `20261205T162011948Z-07711fed`。后续复审文档记录了修复和隔离复验；应将修前记录与修后回执分开阅读。

## 已留存版本验证

### 标准沙盒构建 `20261205T201104488Z-2aa19eb6`

[本地验收复审](../delivery/pingan-local-acceptance-followup-20261206.md)记录该构建的 Setup SHA-256 为 `42c71be011e0bc6e38fba0f4ac20adce89fab456a33a40001bb4997158a91af4)，归档核对覆盖 527 个源码文件和 121 个冻结静态资源。隔离验证覆盖首页/账本/历史/设置、自选与研究联动、角色配置、模型探测/会话/记忆、微信二维码及无前缀消息、资金和多股模拟委托、T+1、费用、受控撮合、升级退出、冷开和跨目录迁移。

成交场景使用固定时间、受控盘口或替身 SDK；例如周日提交后等待行情，再以受控周一盘口产生模拟成交。复审明确指出：正常桌面挂单轮询仍缺生产盘口读取器，自然盘中成交和冷重开仍需合格授权来源验证；真实微信、第二台 Windows 和平安接口也未完成现场验收。因此这些结果不能证明自然行情自动成交或券商实盘能力。

[修前验收记录](../delivery/pingan-local-acceptance-20261206.md)及其[原始 JSON](../delivery/pingan-local-acceptance-20261206.json)保留了 `07711fed` 上休市成交、盘口深度、DAY 到期、幂等和账本损坏等失败样本。不要把这组修前失败误写成 `2aa19eb6` 的修后回归结果，也不要把受控模拟成交解释为真实行情成交。

### 覆盖升级候选 `20261206T072617874Z-aa91c21a`

[当前交接记录](CURRENT_STATE.md)和[安装回执](../../dist/20261206T072617874Z-aa91c21a-setup/setup-release.json)记录：候选包对 `2aa19eb6` 基线和已装配旧账户分别执行隔离原地升级复核，沙盒资料核对 5 个文件、旧装配资料核对 12 个文件；交接还记录了回滚副本核验及备份同址恢复。回执状态为 `COMPLETE`，两种 `used_profile_upgrade` 场景均为 `PASSED`。旧布局此前会报 `PREASSEMBLY_SOURCE_LAYOUT_UNVERIFIED`。

同一回执仍标注 `source_freshness=NOT_CHECKED`、`user_paper_uat=NOT_READY`。该包的隔离升级成功不代表真实日用账户覆盖升级、用户现场安装、真实微信登录或交易验收。它也没有证明当前未测的查询路由窄改已经进入安装包。

## 隔离实机报告与真实用户验收

历史记录中“实机”包括隔离 Chromium/Edge、隔离资料目录、原生窗口/安装引擎、受控 HTTP 微信服务和替身盘口。它们可以验证特定页面、安装、退出、冷开和模拟回执；不等同于用户真实 Windows 账户、真实手机扫码/收信、第二台电脑或真实券商。

在沙盒复审中，替身 SDK 和受控盘口产生了模拟成交并在隔离 EXE 冷开后对账；平安券商调用保持锁定，外部调用数为零。产品当前仅有本地仿真证据。

## 最新查询问题与未测窄改

在上一发布冻结源码中，以下微信输入被用户复现为 `TOPIC`，且空候选时仍要求输入证券代码：

- “查询我当前仓位，选股持仓等信息”
- “查询我当前选股持仓等信息”
- “查看我的自选股”

工作树中的四文件改动针对本地状态查询分流和微信回复行为，并补有相应测试用例。由于用户叫停，尚无测试结果和新包证据；本节只记录工作树现状，不宣称问题已修复。

当前 `sandbox_chat_router.py` 的 `_plan_freeform_actions` 是有界的 `action_planner`，仍由关键词分支先行：只有 `SINGLE + auto` 且命中请求/动作词等条件时才调用；模型调用限时 4 秒，异常、格式错误或空计划返回空动作。它不是每轮自由表达统一经过的会话调度器。

## 仅提案：统一会话调度设计

用户最新要求是先研究方案，尚未授权把这个方案写入代码。提案方向为：每轮由一个调度器判断用户语义，分派本地确定性查询、研究或交易动作；保留否定、更正、条件和动作依赖；查询和确认由本地确定性逻辑执行；合约、隐私、权限和模型不可用边界由确定性门禁控制。支持国内、海外和本地模型后端；最多三轮有限评估，任何错误路径都不得写账本。

可参考的官方资料：

- [Rasa Pro Dialogue Understanding](https://learning.rasa.com/rasa-pro/dialogue-understanding/)
- [LangGraph workflows and agents: routing](https://docs.langchain.com/oss/python/langgraph/workflows-agents#routing)
- [OpenAI Agents SDK: agents as tools example](https://github.com/openai/openai-agents-python/blob/main/examples/agent_patterns/agents_as_tools.py)
- [OpenAI Agents SDK: human-in-the-loop approvals](https://openai.github.io/openai-agents-python/human_in_the_loop/)

这些是研究参考，不代表项目已经采用 Rasa、LangGraph 或 OpenAI Agents SDK，也不代表方案已经定稿或实施。

## 后续待办与证据边界

1. 保留当前四文件未测改动，待明确恢复实施后，对对应本地状态查询和微信路由用例做一次定向验证，再决定是否打包。
2. 将统一调度提案细化为意图/动作结构、确认边界、错误与账本零写入约束，以及不超过三轮的收敛规则；本阶段不改代码。
3. 平安接入需先确定获准渠道，再单独验收认证、委托/撤单回报、费用、资金与持仓对账。真实微信、真实 Windows 用户路径和自然盘中行情也各自需要对应现场回执。

## 工作树依据

- [当前状态](CURRENT_STATE.md) · [下一步](NEXT_STEPS.md) · [V4 需求审计](V4_REQUIREMENTS_AUDIT.md)
- [2026-12-06 本地验收复审](../delivery/pingan-local-acceptance-followup-20261206.md) · [修前验收记录](../delivery/pingan-local-acceptance-20261206.md) · [原始 JSON](../delivery/pingan-local-acceptance-20261206.json)
- [旧标准包归档核验](../../dist/20261205T201104488Z-2aa19eb6/workspace-archive-verification.json) · [新升级候选归档核验](../../dist/20261206T072617874Z-aa91c21a/workspace-archive-verification.json)
- `sandbox_chat_router.py` · `personal_weixin.py` · `test_local_sandbox_paper.py` · `test_personal_weixin.py`
