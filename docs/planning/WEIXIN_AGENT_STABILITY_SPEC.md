# AstraQuant（QuantVista）微信端对话、工作流、Agent 工具链与长期稳定性改造规格书（Codex / DOT 执行版）

> **文档用途**：本文档为可直接交给 Codex（DOT）按 DAG 依赖顺序逐包执行的工程实施规格书。
> **背景问题**：
> 1. 微信 ClawBot 发送 `查询持仓` 正常返回，但发送 `立即运行定时任务`（任务：`帮我找3支适合短线买入的股票`）时，连续触发 **2 条报错**（1 条无标题 + 1 条带任务标题），且底层原因被折叠为笼统文案 `当前所选模型服务调用失败，请检查 API Key、额度或网络连通性。`。
> 2. 微信端缺乏移动端适配渲染、多轮口语指代消解、高危操作确认门禁、工具动态分组与载荷裁剪、Code-First 选股漏斗，以及面向长期使用的持久化队列、固定预算长上下文组装和防污染记忆体系。

---

## 一、全局工程约束与 Pre-Flight 纪律（强制遵守）

Codex / DOT 在执行任意工作包（`WP-01` ~ `WP-09`）前，必须严格遵守以下红线：

1. **禁止向巨型存量文件堆砌新逻辑**：
   - `src/aq_next/paper_application.py`（~1MB）、`src/aq_next/persistence/ledger.py`（~700KB）、`src/aq_next/runtime.py`（~646KB）、`src/aq_next/providers/budgeted.py`（~501KB）、`src/aq_next/sandbox_multi_agent.py`（~296KB）、`src/aq_next/sandbox_chat_router.py`（~225KB）体量极大。
   - **所有新增核心逻辑必须落在本文档指定的 `[新增]` 独立模块中**，巨型旧文件仅允许做最小化、可追踪的薄挂载（Hook / Wiring）。
2. **先读现有签名，严禁破坏既有契约**：
   - 动工前必须先读取目标文件的现有函数签名、数据模型与测试夹具。
   - 严禁破坏桌面端 Web UI API 契约、`persistence/ledger.py` 账本结构及 `execution/paper_risk_gate.py` 硬风控闸门。
3. **绝对脱敏红线**：
   - 任何诊断日志、微信报错回复、`/trace` 输出与持久化记录中，**严禁出现 API Key（如 `sk-...`）、Authorization Header、Token 或本地敏感绝对路径**。
4. **单包闭环与 2 次止损原则**：
   - 必须按下方 DAG 依赖顺序逐包推进，每包写完对应单测并全部跑绿后立即提交/交付，严禁顺手重构无关代码。
   - 若同一测试连续修复 **2 次** 仍失败，必须立即停止并输出根因定位与阻塞点。

---

## 二、工作包依赖图（DAG）与执行总览

```text
[WP-01 模型诊断码与自动降级] ──┬──► [WP-02 微信三态异步与推送幂等去重] ──► [WP-03 微信卡片渲染与会话槽位]
                              │                                                   │
                              └──► [WP-05 Agent工具分组/中间件/聚合工具] ──────────┼──► [WP-04 L0/L1/L2路由与高危二次确认]
                                                   │                              │
                                                   └──────────────────────────────┴──► [WP-06 Code-First选股漏斗与回归评测]
                                                                                                    │
                              ┌─────────────────────────────────────────────────────────────────────┘
                              ▼
                  [WP-07 持久化队列、单会话车道与崩溃自愈看门狗]
                              │
                              ▼
                  [WP-08 5层确定性上下文组装器、工具载荷裁剪与跨日压缩]
                              │
                              ▼
                  [WP-09 四层防污染记忆、微信记忆治理口令与长期混沌验收]
```

| 工作包 | 阶段 | 核心目标 | 前置依赖 |
| :--- | :--- | :--- | :--- |
| **WP-01** | P0 止血 | 结构化模型诊断码、定时任务配置/密钥对齐、自动备模 Fallback | 无（起点） |
| **WP-02** | P0 止血 | 消除微信双推、建立 Ack + 单通道异步终态推送、新增 `/trace` & `/last` | WP-01 |
| **WP-05** | P1 核心 | 工具动态分组、入参自动纠偏、输出 Token 截断、高内聚聚合工具 | WP-01（可与 WP-02/03 并行） |
| **WP-03** | P1 体验 | 微信防折行卡片渲染、超长自动归档与 `详情 #id`、口语短指代槽位 | WP-02 |
| **WP-04** | P1 安全 | L0/L1/L2 三级分流隔离、硬写操作 4 位口令二次确认与风控预检 | WP-03、WP-05 |
| **WP-06** | P2 闭环 | 短线选股 4 步 Code-First 漏斗、30+ 微信场景自动化回归评测集 | WP-04、WP-05 |
| **WP-07** | P3 长期 | SQLite 持久化 Inbox/Outbox、单会话串行车道、孤儿任务自愈与心跳看门狗 | WP-06 |
| **WP-08** | P3 长期 | 5 层固定预算上下文组装器、历史工具载荷裁剪、跨日/超轮次滚动压缩 | WP-07 |
| **WP-09** | P3 长期 | 四层防污染记忆（实时账本真值覆盖）、微信记忆口令、四大长期压测验收 | WP-08 |

---

## 三、分包精细化实施规格（WP-01 ~ WP-09）

### WP-01：模型调用结构化诊断码、配置对齐与自动降级

**P0 交付阻断（Windows 全新用户）**：候选 `8ccc4eb` 的冷安装在 `VALIDATE_PATHS / INSTALL_PATH_REJECTED` 退出；全新标准账户缺少默认 QA 安装路径的父目录 `%LOCALAPPDATA%\Programs`。Setup 核对包身份后仅补建此单层固定目录，保留目录/重解析检查及原生发布。验收用新标准用户，不手工预建目录；旧候选的构建和 66 项 Windows 微信专项通过不替代新包安装回执。修复候选 `cc22f63` 的隔离实测：未预建父目录，Setup 退出 0，安装回执和 EXE 与冻结构建一致，真实窗口、健康端点、页面及静态资源、两次安全退出和不同进程的冷重开均通过。次级 Windows 登录下托盘走显式降级，未验标准交互登录的托盘、外部微信。

**P0 修复（同一运行号重复出网）**：在桌面「立即运行」和后台到点入口，各复现超时、限流后调度层重跑整轮，第二次结果覆盖首个失败。当轮只执行一次，模型层仍可在明确 429/5xx 时按既有授权切一次备模；超时结果不明时不重发，保留首次终态。下一独立计划槽仍正常执行。

**P0 修复（严格消息角色）**：原生与 ReAct 的开场请求都曾把历史、预取证据与用户任务拆成连续三条 `user`；统一折叠为一条，不把历史或数据提升为系统指令。ReAct 最终合成也用两条消息保留当轮证据，不在尾部追加第二条 `system`。严格角色夹具及调度／桥接／研究定向套件合计 119 项通过；不把夹具等同于具体线上供应商的现场验收。

#### P0 必修：工具调用后最终合成不能被文本入口拒绝

- 已在归档基线的合成复现中确认：达到工具步数上限（或剩余时间触发提前合成）后，运行时禁用工具却继续传送原生工具历史。文本入口在出网前拒绝 `role: tool` 或没有文本的助手工具调用，返回 `REQUEST_INVALID`，随后被折叠为 `DISPATCH_PROVIDER_FAILED`。这不等同于原始微信请求的服务端故障已取证；双推根因仍待用同一 `run_id` 单独归因。
- 复用已脱敏的工具观测，最终合成发送纯文本：原任务、已有来源/时间/事实和失败缺口。不得重跑工具、传送原工具角色、放松证据校验，或用换 Key、加输出 Token、切备模掩盖本地请求错误。
- 定向验收：触发原生工具强制合成，最后一次成功观测的特有事实、来源和失败缺口必须出现在最终输入；严格文本校验通过；最后返回可见、有证据的报告而不只是构造成功；本地校验失败明确标记阶段和受控错误码，不触发备模。
- 仅模拟。微信确认流程不得连接券商执行，数据用途闸门保持原样。
- 备模仅用于定时只读研究。只在收到明确限流或上游 5xx 时，于当前模型调用内切换一次；备模必须是另一项已单独授权的同协议云端连接，发送前再次校验凭据授权。网络超时、取消、结果不明及本地请求错误不重复发送。切换不会重跑工具、重新发出任务或改变默认绑定。

#### 1. 目标与边界
解决定时任务调用模型失败时错误被黑盒折叠的问题；审计并统一桌面主聊天与定时任务的模型配置/密钥/代理读取路径；接通主备模型自动降级。

#### 2. 涉及文件
- `[新增]` `src/aq_next/providers/invocation_diagnostics.py`
- `[修改]` `src/aq_next/providers/configured_model.py`
- `[修改]` `src/aq_next/providers/budgeted.py`
- `[修改]` `src/aq_next/providers/model_fallback_discovery.py`
- `[修改]` `src/aq_next/sandbox_scheduled_tasks.py`
- `[只读审计]` `src/aq_next/providers/settings.py`、`src/aq_next/providers/team_model_config.py`、`src/aq_next/providers/secret_store.py`

#### 3. 核心数据契约（`invocation_diagnostics.py`）
```python
from dataclasses import dataclass
from enum import Enum

class ModelErrorCode(str, Enum):
    AUTH_INVALID = "AUTH_INVALID"                    # 401/403 或 SecretStore 未读到 Key
    QUOTA_EXHAUSTED = "QUOTA_EXHAUSTED"              # 402 余额不足
    RATE_LIMITED = "RATE_LIMITED"                    # 429 RPM/TPM 限流
    CONTEXT_OVERFLOW = "CONTEXT_OVERFLOW"            # 400 上下文超限
    LOCAL_BUDGET_CAP = "LOCAL_BUDGET_CAP"            # budgeted.py 本地预算熔断
    NETWORK_TIMEOUT = "NETWORK_TIMEOUT"              # 超时/代理不可达
    SSL_CERT_ERROR = "SSL_CERT_ERROR"                # 打包环境 CA 证书失败
    LOCAL_RUNTIME_OFFLINE = "LOCAL_RUNTIME_OFFLINE"  # 本地 llama/qwen 未启动
    UPSTREAM_5XX = "UPSTREAM_5XX"                    # 500/502/503/504
    UNKNOWN_ERROR = "UNKNOWN_ERROR"

@dataclass(frozen=True)
class ModelFailureDiagnostic:
    error_code: ModelErrorCode
    provider_id: str
    model_id: str
    http_status: int | None
    retryable: bool
    fallback_eligible: bool
    user_summary: str          # 面向微信用户的一句话可操作文案
    safe_debug_detail: str     # 脱敏后的底层异常摘要（供 /trace 与日志使用）
```

#### 4. 实施步骤
1. 审计 `sandbox_scheduled_tasks.py` 读取模型配置与密钥的路径，统一收口至与主聊天一致的 `resolve_effective_model_config()`；若读不到 Key，直接抛出 `AUTH_INVALID` 而不向远端发空 Key。
2. 在 `invocation_diagnostics.py` 实现 `classify_model_exception(exc, provider_id, model_id) -> ModelFailureDiagnostic`，精确识别 HTTP 状态码、超时、SSL、本地预算超限、本地推理服务未启动，并对 `safe_debug_detail` 执行正则脱敏。
3. 在 `configured_model.py` 与 `sandbox_scheduled_tasks.py` 透传 `ModelFailureDiagnostic`，禁止中间层覆盖为笼统中文报错。
4. 当 `fallback_eligible=True`（`RATE_LIMITED`、`UPSTREAM_5XX`；超时不重发）时，调用 `model_fallback_discovery.py` 自动切换备选模型（最多切 **1 次**）并记录 `fallback_trace`。
5. 将定时研究每次模型尝试的 `trace_id`、`provider_id`、`model_id`、`latency_ms`、`error_code`、`fallback_used` 按运行编号留在已有定时任务回执；调用标识与预算模块的请求标识一致。只记录允许字段，区分请求准备与调用阶段，未经发送的准备失败不当成网络请求。已有 `research/tool_records.py` 继续只记工具调用，不另外复制模型日志。

#### 5. 验收标准
- 新增 `tests/test_model_invocation_diagnostics.py`，覆盖 7 类异常分类、脱敏校验、429/5xx 自动切备模且最多切 1 次。
- 运行 `scripts/verify_runtime_readiness.py` 与 `scripts/verify_product_negative_paths.py` 通过。

---

### WP-02：微信三态异步通信、幂等推送去重与 `/trace` 排障指令

#### 1. 目标与边界
根除手动触发定时任务后出现“无标题报错 + 带标题报错”双重刷屏；建立 `Ack -> 后台执行 -> 单通道终态推送` 机制；支持微信内 `/trace` 自助排查。

#### 2. 涉及文件
- `[新增]` `src/aq_next/weixin_delivery.py`
- `[修改]` `src/aq_next/personal_weixin.py`
- `[修改]` `src/aq_next/personal_weixin_gateway.py`
- `[修改]` `src/aq_next/notifications.py`
- `[修改]` `src/aq_next/sandbox_scheduled_tasks.py`

#### 3. 核心数据契约（`weixin_delivery.py`）
```python
from dataclasses import dataclass
from typing import Literal

@dataclass(frozen=True)
class DeliveryReceipt:
    run_id: str                # 全局唯一任务号，如 "T20261208-0104"
    phase: Literal["ack", "terminal"]
    channel: Literal["weixin"]
    dedupe_key: str            # f"{run_id}:{phase}"
    sent_at: float
```

#### 4. 实施步骤
1. 实现线程安全、带 24h TTL 的 `WeixinDeliveryGuard`，提供 `claim_delivery(run_id, phase) -> bool`。同一 `run_id` 的成功与失败共用 `terminal` 键，确保单次任务终态**严格只推送 1 条微信消息**。
2. 改造微信触发 `立即运行定时任务` 路径：生成 `run_id` → 提交后台异步执行 → 同步接口仅回复 `ack`（`已受理【定时任务 · ...】，任务号 #T0104，完成后推送结果`）；移除同步等待失败后重复发送无标题报错的分支。
3. 在微信网关/路由层新增零 Token 排障口令 `/last`、`/trace`、`/trace #<run_id>`，直接读取并展示最近任务或指定任务的结构化诊断摘要（严格脱敏）。

实施收口说明：已验证的桥接会话且开启通知时，只读 `run_now` 才走异步（其他档位和未开启通知保留原流程）。即时受理不运行模型；已有调度 worker 处理落盘任务；结果与失败共用同一 `TASKRUN-<run_id>` 投递键，绑定变更时不转发旧结果。账号内可以查回执。原插件可在同一进程内处理“发送成功、回执丢失”而不重发；尚不能把该行为外推到微信网关进程正好在发送成功与确认之间崩溃的情形，该窗口保留给 WP-07 持久化和真实通道验收。

#### 5. 验收标准
- 新增 `tests/test_weixin_delivery_idempotency.py`：重复投递同一 `run_id` 终态 3 次仅发 1 次；模拟定时任务失败仅发 1 条 Ack + 1 条带标题清晰诊断消息；`/trace` 返回脱敏诊断且不含敏感字段。

---

### WP-03：微信专用卡片渲染器与短指代会话槽位

#### 1. 目标与边界
解决桌面端 Markdown 表格在手机微信折行难读、长文刷屏，以及口语多轮追问（`它`、`第1只`、`1,2`）无法承接上下文的问题。

#### 2. 涉及文件
- `[新增]` `src/aq_next/weixin_formatter.py`
- `[新增]` `src/aq_next/weixin_session_state.py`
- `[修改]` `src/aq_next/personal_weixin.py`
- `[修改]` `src/aq_next/sandbox_session_dispatcher.py`
- `[修改]` `src/aq_next/home_memory.py`
- `[修改]` `src/aq_next/research/archives.py`

#### 3. 核心数据契约（`weixin_session_state.py`）
```python
from dataclasses import dataclass

@dataclass
class WeixinSessionSlots:
    session_id: str
    last_symbols: list[str]        # 最近提及的标准化代码，如 ["002023.SZ"]
    last_candidates: list[dict]    # 最近选股有序候选列表，支持 "第1只"/"1,2"
    last_run_id: str | None        # 最近归档任务号，支持 "详情 #T0104"
    last_intent: str | None
    pending_confirm: dict | None   # WP-04 待确认硬写动作
    updated_at: float              # 默认 TTL = 1800s（30 分钟）
```

#### 4. 实施步骤
1. 实现 `weixin_formatter.py`：剥离/扁平化多列 Markdown 表格；采用“标题+任务号 → 核心结论与关键数字 → 风险/失效位 → 快捷后续指令”四段式；单条默认限制 ≤ 480 字。
2. 超长文本自动归档至 `research/archives.py`（以 `run_id` 为键），微信端仅发精简摘要并附 `回复“详情 #<run_id>”查看完整分析`；支持确定性分页读取 `详情 #<run_id>` 与 `下一页`。
3. 实现 `resolve_weixin_references(text, slots)`：在路由前自动消解 `它/这只/该股`（`len(last_symbols)==1` 时自动补全）与 `第N只/1,2`（映射 `last_candidates`）；每轮结束后回写槽位。

#### 5. 验收标准
- 新增 `tests/test_weixin_formatter_and_slots.py`：含 5 列 Markdown 表格与 1,500 字研报渲染后无 `|---|` 语法、长度 ≤ 520 字且可凭 `详情 #<run_id>` 召回；验证 `查询持仓 -> 看下它走势` 与 `选股 -> 把第2只加自选` 精准映射。

---

#### 当前云端实现与验收边界
- 只读定时任务的微信卡片 ≤480 字；折叠表格、保留数字和任务号。通过「详情 #任务号」「下一页」从已有账户运行记录分页读取，无模型调用；同一消息重放不会重复翻页。手动微信报告限定原绑定会话；后台定时报告限当前账户已开启微信通知的记录。报告使用同一账户存储的独立留存区，脱离每任务 10 次运行缓存；每账户保留最近 30 天最多 150 份。新存报告不复制交易档位结果，旧版缓存有同范围的兼容回查。
- 微信同一会话将已返回的结构化标的保留 30 分钟；只有明确的只读查询、加入自选短句消解单只和序号。空、多义、越界时要求输入代码，不触碰订单、资金或交易风控。微信手动报告收到网关正向 ACK 后，可用同一 run_id 的已核验候选承接追问；同步试跑也以本次运行的结构化核验结果回填。后台计划型跨会话报告不自动切换候选。已通过重新打开账户后读取第 12 次运行之前已滚出的第一份报告；跨账户、跨绑定和过期均拒绝。
- 实际本机 HTTP 桥接与单测共 9 项通过。扩展套件另有两项需要 Windows DPAPI，Linux 上无法验收。不等同于外部微信实测。

### WP-04：三级意图路由（L0/L1/L2）与高危操作两段式口令确认

#### 1. 目标与边界
将微信消息明确划分为 L0（0-Token 确定性快路径）、L1（轻量单 Agent）、L2（异步重工作流）三级，并对高危写操作实施 4 位确认码两段式门禁。

#### 2. 涉及文件
- `[新增]` `src/aq_next/weixin_intent_router.py`
- `[新增]` `src/aq_next/weixin_confirmation_gate.py`
- `[修改]` `src/aq_next/sandbox_chat_router.py`
- `[修改]` `src/aq_next/sandbox_session_dispatcher.py`
- `[修改]` `src/aq_next/sandbox_dispatch_actions.py`
- `[修改]` `src/aq_next/sandbox_action_policy.py`
- `[只读复用]` `src/aq_next/execution/paper_risk_gate.py`

#### 3. 路由与门禁规则
- **L0 确定性快路径（0 Token，<1.5s）**：查持仓、查资金、查委托/成交、查单股现价、查/启停定时任务、`详情 #id`、`/trace`、`/last`、`确认 XXXX`、`取消`。绝对不触碰 LLM。
- **L1 轻量单 Agent（≤3 轮工具，≤15s）**：个股诊断、双股对比、公告/新闻解读、加删自选、设提醒。
- **L2 异步重工作流（先发 Ack，后台 ≤90s）**：选股任务、盘后全账本复盘、定时任务手动立即运行、多角色研判。
- **操作分级门禁**：
  - `READ_ONLY`：直接执行。
  - `SOFT_WRITE`（加删自选、改提醒/定时时间）：直接执行并附撤回提示。
  - `HARD_WRITE`（买入、卖出、撤单、清仓、改风控红线）：先过 `paper_risk_gate.py` 预检（不通过直接拒）；通过后生成 4 位数字码（`TTL=90s`）存入 `pending_confirm` 并发送预检确认卡；仅当用户回复 `确认 XXXX` 且未过期时一次性消费放行。

#### 4. 验收标准
- 新增 `tests/test_weixin_router_and_confirm_gate.py`：断网/无模型下 L0 全通；下单指令被拦截并生成 4 位码；错误码/超时码/重放码均被拦截，正确码一次性放行。

---

#### 当前云端实现与验收边界
- 微信模拟委托（明确价量也不直下）、撤单、提案批准、清空等硬操作使用四位回执码、有效 90 秒、先持久化占用再执行；原码只读回执，不做第二次操作。既有账本预览和提交预检不变，不接券商。资金不足的多票后续在预检落明确失败项，可重新发起失败项；已经挂单的旧码不能被用来无确认推进后续委托。冷静期「取消」仍直接拦截。
- 已把微信持仓/余额/历史/最近本地参考行情走无模型查询；本地留存参考价不会伪装实时价。L1 工具 Agent 最多 3 步/15 秒，端到端模型调度仍需集成监测。原 WP-02 日历任务异步仍适用；临时选股、复盘、多角色询问的通用异步派发仍待 WP-07 落地。L0 耗时门槛尚未做真实微信测量。
- 49 项 Linux 隔离路径通过（含首次确认、过期码、误码、跨消息重放、强制中断恢复）；另两项 Windows DPAPI 无法在本环境核验。

### WP-05：Agent 工具动态分组、入参中间件、输出预算截断与聚合工具

#### 1. 目标与边界
解决工具过多导致选错工具、多轮原子调用耗时高、参数格式报错死循环，以及大段行情 JSON 撑爆上下文的问题。

#### 2. 涉及文件
- `[新增]` `src/aq_next/sandbox_tool_middleware.py`
- `[新增]` `src/aq_next/sandbox_composite_tools.py`
- `[修改]` `src/aq_next/sandbox_agent_tools.py`
- `[修改]` `src/aq_next/sandbox_agent_runtime.py`
- `[只读复用]` `src/aq_next/ashare_symbol_resolver.py`、`src/aq_next/research/tool_records.py`

#### 3. 核心数据契约（`sandbox_tool_middleware.py`）
```python
from dataclasses import dataclass

@dataclass
class ToolEnvelope:
    ok: bool
    data: dict | list | None
    summary: str                 # 供 LLM 快速阅读的一句话摘要
    error_code: str | None
    retryable: bool              # False 时 Agent 禁止用相同参数重试
    fallback_hint: str | None
    truncated: bool = False
```

#### 4. 实施步骤
1. **工具动态分组**：为 `sandbox_agent_tools.py` 工具打标 5 组（`portfolio_ops`、`market_screening`、`research_news`、`schedule_alerts`、`order_execution`），单次请求仅挂载 1~2 组（≤ 8 个工具）。
2. **统一执行中间件**：
   - Pre-hook：经 `ashare_symbol_resolver.py` 自动将简称/无后缀代码归一为 `XXXXXX.SZ/.SH/.BJ`；买入股数自动校验 100 股整手。
   - Post-hook：输出强制预算上限（≤ 3,500 字符 / 约 1,500 tokens），超限裁剪并设 `truncated=True`。
   - 死循环熔断：记录 `(tool_name, canonical_args_hash)`，重复调用 >1 次或对 `retryable=False` 重试时强制中断。
3. **新增 2 个粗粒度聚合工具（`sandbox_composite_tools.py`）**：
   - `get_stock_decision_brief(query, include_news=True)`：一次并行组装规范化代码、板块涨跌停属性、实时行情+近 5 日量价指标、当前持仓/盈亏/仓位、近 3 条公告新闻（单子源超时 3s 降级标记）。
   - `screen_short_term_candidates(style="momentum", limit=15)`：返回硬规则初筛后的精简候选特征表。

#### 5. 验收标准
- 新增 `tests/test_sandbox_tool_middleware.py`：验证代码归一、20,000 字符载荷截断至 ≤ 3,600 字符、死循环熔断、`get_stock_decision_brief` 单轮返回完整摘要。

---

#### 当前云端实现与验收边界
- Weixin 配置链和定时模型调用按意图最多暴露两组、八个可用工具。实发工具名必须出现在本轮清单。已存在的低风险/高风险策略保持原样；业务写工具改为串行，非只读业务不能用只读回调执行。
- 研究工具采用统一代码/有限简称解析；订单保持原输入及原预检，不自动修订单。相同数字代码的多种写法去重；同一轮重复请求不再打到供应商，工具回执保留受控码。复用既有输出投影（≤1800 字符）和参数上限。
- 聚合单股简报和自选候选为只读，使用已有可用回调，缺子源显式标记；模型端没有交易证据，不填编造涨跌停或缺失字段。全市场漏斗与纪律筛查在 WP-06；真实上游数据质量和 Windows 没有在本轮验收。
- 47 项工具链/模型/定时回归通过，覆盖 20,000 字符投影、归一、重复拦截、聚合和越权工具不执行。

### WP-06：短线选股工作流改造（Code-First 漏斗）与自动化回归评测

#### 1. 目标与边界
将 `帮我找3支适合短线买入的股票` 改造为 4 步 Code-First 确定性漏斗（LLM 仅调用 1 次），并沉淀 30+ 微信场景离线回归评测集。

#### 2. 涉及文件
- `[新增]` `src/aq_next/research/short_term_screener.py`
- `[修改]` `src/aq_next/sandbox_scheduled_tasks.py`、`src/aq_next/sandbox_multi_agent.py`、`src/aq_next/research/controlled_graph.py`
- `[修改]` `scripts/eval_sandbox_agent.py`、`scripts/eval_session_dispatcher.py`、`scripts/session_dispatch_mock.py`
- `[只读复用]` `src/aq_next/data/four_board_spot_quotes.py`、`src/aq_next/execution/ashare_market_rules.py`、`src/aq_next/research/graph_checkpoints.py`

#### 3. 四步漏斗架构（`short_term_screener.py`）
1. **Stage 1（纯 Python，0 Token）**：拉取全市场行情，硬剔除 ST/*ST、退市、停牌、次新、一字涨跌停、日成交额 < 2 亿；按量比/换手/趋势打分截断至 **Top 15~20** 并写 Checkpoint。
2. **Stage 2（并行证据打包）**：并发拉取近 5 日量价与最新公告/舆情，单源超时 3s 跳过并写 `data_warnings`。
3. **Stage 3（LLM 单次精排）**：将压缩候选表（≤ 4,000 tokens）经 WP-01 通道发给模型，严格输出 JSON（`market_regime_note`、`picks[3]` 含 `symbol/name/entry_thesis/risk_warning/invalidation_price`、`reserve_symbols`）。
4. **Stage 4（Python 硬后验与递补）**：校验返回代码必须存在于 Stage 1 候选池（杜绝幻觉代码）、非黑名单、当前账户可用资金买得起 1 手；不通过自动从 `reserve_symbols`/候选池递补。结果经 WP-03 渲染、WP-02 单推，明细归档。

#### 4. 验收标准
- 在 `eval_session_dispatcher.py` 与 `eval_sandbox_agent.py` 新增 30+ 微信用例（L0 快路径 6 例、多轮指代 6 例、高危确认 6 例、模型故障降级 6 例、工具与选股漏斗 6 例），新增套件通过率 **100%**（总通过率 ≥ 95%）。

---

#### 当前云端实现与验收边界
- 短线选股型只读定时任务进入 Code-First：已授权投研端点只查询账户自选，硬筛金额、可用股数条件、ST/退市/停牌、一价区间和可验证时点；不使用已配置为执行的档位。上市时长与近五日量价需有证据，公告缺源必须明示。一轮模型仅排序有限候选（原 WP-01 已授权备模仍受同一预算），核验模型输出代码和候补后只给研究结果；没有资格或模型不可用即不凑数。运行记录保存范围、初筛候选与排除量，不写交易执行证据。
- 现有四板筛选强依赖独立冻结目录和授权，仅产出候选及覆盖记录。个人沙盒没有该输入，因此本实现不展示全市场结果；没有充足自选行情来源证据时留缺口。未测真实云模型 / 平安投研调用。
- 68 项定向回归通过（包含 32 项漏斗参数、候补、意图和配置调度），并独立运行现有 Agent 与会话路由离线评测。未将漏斗单测替代五类完整 30 项微信端验收矩阵，待 WP-09 集成收口。

### WP-07：微信持久化收发队列、并发车道与崩溃自愈看门狗

#### 1. 目标与边界
确保长期运行下微信消息不丢不重、并发不串台、重启/休眠唤醒后无孤儿任务、微信登录态掉线能主动告警。

#### 2. 涉及文件
- `[新增]` `src/aq_next/weixin_durable_queue.py`
- `[新增]` `src/aq_next/weixin_watchdog.py`
- `[修改]` `src/aq_next/persistence/sqlite_schema.py`（新增 `weixin_inbox`、`weixin_outbox`、`weixin_workflow_runs` 三表）
- `[修改]` `src/aq_next/personal_weixin_gateway.py`、`src/aq_next/personal_weixin_runtime.py`、`src/aq_next/paper_host_lifecycle.py`

#### 3. 实施步骤
1. `weixin_inbox` 以 `wx_msg_id` 为唯一主键，先落盘再消费；`weixin_outbox` 支持失败指数退避补发（2s → 5s → 15s）及超限降级通知。
2. 实现 `SessionLaneLock`：同 `session_id` 内 L0/L1 严格串行，L2 异步派发不阻塞车道。
3. 实现 `weixin_watchdog.py`：宿主启动时扫描心跳超时 >120s 的 `RUNNING` 孤儿任务，标记 `INTERRUPTED` 并通过 Outbox 补发状态；每 60s 探活微信登录态与外部数据源熔断器（滑动窗口 2 分钟失败 3 次熔断 5 分钟）。

#### 4. 验收标准
- 新增 `tests/test_weixin_durable_queue_and_recovery.py`：验证重复 `wx_msg_id` 仅执行 1 次、同会话并发 3 消息严格串行、强杀重启自动回收孤儿任务并补发唯一终态通知。

---

#### 当前云端实现与验收边界
- 复用原有原子写入的账户调度与桥接记录。明确的微信临时短线筛选、指定标的多角色研判、完整复盘以绑定会话计入同一持久队列，不新增永久任务；提交后才回复受理。相同微信请求返回同一运行号，临时任务从不进入交易档位。已开始任务过 120 秒无人完成则落单个中断状态；重启不重复消费。原先的微信单会话串行处理保持。
- 新网关发送任务报告前先向桌面落独占发送声明。明确未开始的发送按 2/5/15 秒退避；发出与否无法确认的事件标记 UNKNOWN，不擅自重发，可凭任务号查报告。同一进程补交 ACK 不再调用发送。真实上游不支持跨端事务/统一幂等键，外部无严格 exactly-once 或必达保证。心跳只证明桌面收到轮询，不证明外部微信已登录。桥接临时记录 30 天清理。
- 31 项 Python（含真实进程强杀）与 7 项 Node 网关适配测试通过。未引入独立 SQLite 表、未完成通用来源熔断或外部登录态主动告警；真实网关及 Windows 冷安装仍待验。

### WP-08：5 层确定性长上下文组装器与自动滚动压缩

#### 1. 目标与边界
确保微信单聊窗口连续运行数百轮后，单次 Prompt Token 稳定锁定在安全预算内（≤ 8,000 tokens），无工具大载荷残留，跨交易日自动保持清醒。

#### 2. 涉及文件
- `[新增]` `src/aq_next/weixin_context_assembler.py`
- `[新增]` `src/aq_next/weixin_context_compactor.py`
- `[修改]` `src/aq_next/sandbox_agent_runtime.py`、`src/aq_next/home_conversation.py`
- `[只读复用]` `src/aq_next/research/openai_responses_input_tokens.py`、`src/aq_next/providers/budgeted.py`

#### 3. 实施步骤
1. 实现 `assemble_weixin_context(...)` 5 层分区组装器：
   - **L1 系统+动态工具**（≤ 1,800 tokens）
   - **L2 实时账本真值区**（≤ 600 tokens，每次实时拉取）
   - **L3 长期用户/策略记忆**（≤ 800 tokens，按标的/意图召回）
   - **L4 滚动阶段摘要**（≤ 1,200 tokens）
   - **L5 近期原始对话**（最近 6~8 轮，≤ 2,000 tokens）
2. 实现 `prune_historical_tool_payloads(messages)`：当前轮工具输出完整可见，历史轮次工具 JSON 压缩为 ≤ 120 字符单行回执。
3. 实现 `WeixinContextCompactor`：达到 10 轮 / 2,000 tokens / 空闲 4 小时 / 跨交易日（08:30）/ 收到 `/new` 时，异步压缩为结构化 JSON 摘要落库；压缩失败降级为规则截断，不阻塞主对话。

#### 4. 验收标准
- 新增 `tests/test_weixin_context_assembler.py`：注入 50 轮含大段行情返回的模拟历史，断言组装 Prompt Token 始终 ≤ 8,000、旧轮次无原始 K 线大 JSON、跨日自动压缩并保留关键决策摘要。

---

#### 当前云端实现与验收边界
- 微信 Agent 按系统/工具、实时账本、长期偏好、阶段摘要、最近对话分区。通过已授权脱敏快照读实时账本；旧金额、持仓、市价和原始历史工具 JSON 不作为账本或执行证据。历史工具回执保留状态/来源，当前条目保留原观测。超预算拒绝发出超限请求；会话入口先裁剪低优先级段落。
- 采用保守的 UTF-8 字节上界（含消息开销代理值）与已有传输约束，无额外对外供应商计数；不能宣称已对每家模型实测精确 token。触发 10 轮、历史 2,000 上界、4 小时或北京时间 08:30 换日时，用现有账户 CAS 保存结构化规则摘要。当前规则压缩是有限本地操作，不调用后台模型；写失败只退回短历史。
- /new 开新会话，旧对话/账户、长期偏好和计划任务不清除，未执行的旧硬确认失效。25 项定向测试通过（含 50 轮大载荷、跨日、真实 HTTP 入口与模型发出前预算）。供应商实取与 100 轮集成测试留 WP-09。

### WP-09：四层防污染记忆存储、治理口令与长期稳定性验收套件

#### 1. 目标与边界
确立“实时账本真值覆盖语义记忆”铁律，防止旧持仓/旧股价污染决策；提供微信端 0-Token 记忆治理口令；建立长期稳定性混沌压测与每日金丝雀巡检。

#### 2. 涉及文件
- `[新增]` `src/aq_next/weixin_memory_store.py`
- `[新增]` `scripts/verify_weixin_long_term_stability.py`
- `[修改]` `src/aq_next/home_memory.py`、`src/aq_next/persistence/knowledge.py`、`src/aq_next/weixin_intent_router.py`、`src/aq_next/sandbox_scheduled_tasks.py`
- `[参考对齐]` `docs/长期使用场景与验收方案.md`、`src/aq_next/persistence/profile_backup_schedule.py`

#### 3. 实施步骤
1. **记忆写入守卫（Memory Write Guard）**：禁止将动态金融事实（如当前持仓股数、实时股价、可用资金）写入 Tier 3 长期记忆；Tier 0 实时账本永远拥有最高优先级。
2. **Tier 2 / Tier 3 分层索引**：Tier 2 情景决策记忆按 `(symbol, trade_date)` 索引，仅按当前标的召回最近 3 条；Tier 3 结构化长期偏好记忆支持同 `key` 覆写并将旧记录标为 `superseded`。
3. **L0 零 Token 记忆治理口令**：接入 `记住：...`、`/memory`、`忘掉 <编号/关键词>`、`/new`。
4. **每日 09:00 金丝雀巡检**：无副作用检查微信心跳 + 账本只读 + 主备模型连通 + 行情源可用性 + 超过 30 天临时队列表清理 + 备份新鲜度校验。

#### 4. 四大长期稳定性验收测试（写入 `scripts/verify_weixin_long_term_stability.py`）
1. **100 轮连续对话压测**：第 100 轮组装 Token 与第 15 轮平稳无膨胀；第 98 轮选股仍准确遵守第 3 轮写入的 `记住：...` 排除规则。
2. **陈旧账本事实免疫测试**：第 5 轮讨论“持有海特高新 500 股”，随后模拟账本清仓；第 30 轮提问当前持仓，必须严格依据 Tier 0 账本回答“无持仓”。
3. **断电/强杀与重连混沌测试**：L2 选股中途强杀重启 + 微信网关重放同 `wx_msg_id`，不重复执行、孤儿任务安全落终态并只推 1 条通知。
4. **上游故障与数据卫生测试**：行情/新闻源连续超时 5 次触发熔断器，后续请求快速降级交付；30 天前临时 Inbox/Outbox 自动清理。

---

#### 当前云端实现与验收边界
- 已有账户存储承载结构化微信偏好（按键更新、保留被替换记录、按编号忘掉），禁止持仓、余额和报价写成长期事实。账户的研究历史只按本轮明确标的回溯去重后的最近三条档案引用；不返回旧仓位、价格或模型原文，微信指定会话档案不可跨会话引用。旧会话的账本事实不会覆盖当前账簿。
- 选股受控行情、日线和新闻适配器按账户/来源有进程内断路：120 秒三次瞬时网络故障则暂避 300 秒；当前范围不是其他所有市场数据端点。每日 09:00 北京时间后的首个已授权微信轮询保存无副作用巡检快照：桥接心跳、账本可读性、主备最近调用的留痕和行情线路状态；备份新鲜度复用当前桌面宿主的最近成功计划备份回执（36 小时窗、明确区分无回执和不可核验），不运行备份、不读取归档正文、不披露引用或路径，也不等价于归档仍可恢复；网络目录探测在轮询返回路径之外运行，仅对当时已授权的云端主服务与至多一个同协议备服务发送有界 `GET /models`，不调用推理、不带研究上下文，不展示密钥或端点，不用目录成功冒充推理成功。授权或微信绑定变化后不发布旧结果。队列清理仍在同一轮询。真实线上主备和外部微信仍需同一候选实测。
- 稳定性套件含第 100 轮预算、旧持仓免疫、第 98 轮读取第 3 轮偏好、进程强杀、故障熔断和保留策略测试；使用隔离账本与受控源，不是外部微信、真实行情、真实模型或 Windows 安装验收。

## 四、直接发给 Codex（DOT）的执行指令模板

> **使用建议**：将本文档保存至 `docs/planning/WEIXIN_AGENT_STABILITY_SPEC.md` 后，按 DAG 顺序逐包向 Codex（DOT）发送以下指令（每包独立 Commit）。

```markdown
请读取仓库根目录 `AGENTS.md` 以及 `docs/planning/WEIXIN_AGENT_STABILITY_SPEC.md`，严格遵守规格书第一节的全部工程约束，**本次仅执行工作包：[WP-01]**。

执行要求：
1. **Pre-Flight**：先检索并阅读本包涉及的现有文件与相关测试，列出你将复用的现有函数签名、数据模型与边界影响（≤ 15 行），确认不破坏桌面端 UI API、账本持久化与风控闸门。
2. **最小侵入实现**：核心新逻辑写入规格书指定的 `[新增]` 模块，巨型旧文件仅做最小化薄挂载。
3. **测试与止损**：编写规格书要求的单测并执行所有验收命令；全部变绿后立即停止，不要修改无关文件。同一测试连续修复 2 次失败则立刻停止并输出根因报告。
4. **交付摘要**：输出修改/新增文件清单、关键接口说明、实际执行的测试命令与通过结果。
```
