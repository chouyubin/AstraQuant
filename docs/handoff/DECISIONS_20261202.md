# 交付决策记录 · 2026-12-02

## D1 非排程意图可用日粒度轮次（已实现 d84d3b6）

用户选定「方案 2」：手动或模型自审的意图可以在任意时刻进入风控，仍为模拟、仍受硬边界约束。

- 排程轮次优先；仅当 `current_round_key(reading) is None` 时落到 `ADHOC-<schedule_id>-<日期>`。
- 整天一个桶，重试不会重置每轮限额；不创建任务、不推进 `next_run_at`、不放行排程轮次。
- `plan_state != ACTIVE`、团队引用被阻断/未核实、读数跨自然日 → 仍返回 None。
- 代码：`src/aq_next/paper_scheduler.py` 的 `ad_hoc_round_key`；`src/aq_next/paper_application.py:4728` 注入 `self._ad_hoc_round_resolver`；测试 `tests/test_ad_hoc_round_key.py`（7 条）。
- **未核验**：真机 `preview_manual_order` 尚未打过，拒绝码是否从 `RISK_ROUND_NOT_READY` 前移仍是推断。

## D2 M2 装配口径选 B（回退 CONFIG/5 打通成交）

用户 2026-12-02 采纳我的建议：**B = 先把「意图 → 委托 → 成交 → 账本」在 CONFIG/5 装配路径上真正跑通**，再决定是否把 CONFIG/7 补成同等能力。

理由：CONFIG/7 的成交能力是硬关断（`src/aq_next/paper_runtime_resources.py:7958-7969` 里 `paper_fill_ready` 只可能在 CONFIG/5 分支为 True，`event_resolver=None` 于 `:8099`），要修它得改编排期事件源与分钟级 bundle 构造器（`paper_bootstrap.py:9335-9404` 只收 13 个人类选项），风险高；CONFIG/5 已有完整撮合分支。

代价（已接受）：CONFIG/5 目前没有 UI 派生路径；顾问通道、日桶、模型路线放开等新能力需往回搬。装配口径变更属线下规则，故按「先跑通一条真路，再统一能力」推进。

后续待办：错过槽位跳过（M3 定时稳定的前提）；三道真实数据墙（上市目录主源、上市观测、PIT 权源）；确定性硬边界模块与结论解耦。

## D3 使用范围：个人自用，不商用（用户 2026-12-02 明确）

许可证约束因此放宽：GPL / LGPL 项目（backtrader、NautilusTrader）在**不再作为商业分发**的前提下可用于本地试用与交叉验证。但 `docs/planning/REUSE_REVIEW.md` 的工程结论不变——**撮合仍自研**，理由不是许可证，而是我们的账本真相源是「事件流 + 检查点 + 防重复入账」，换引擎等于推倒入账语义。变了的部分：可以更放心地拿 backtrader / NautilusTrader 的撮合结果做对照，而不只是 vn.py。

## D4 `preview_manual_order` 请求契约（2026-12-02 取证进度）

- 入口：`PaperApplication.preview_manual_order(*, request: Mapping)`（`src/aq_next/paper_application.py:14998`）→ `src/aq_next/execution/coordinator.py:6002 def preview_manual_order(...)`。
- 已确认必带：`command_key`、`operation`（`SUBMIT` / `REPLACE` / `CLOSE_AVAILABLE`）、`account_id`；CONFIG/7 还需 daily scope 相关字段。
- 在 `coordinator.py:6002+` 扫描到的请求/响应字段（部分为响应体）：`expected_ledger_version`、`proposed_terms`（内含 `side`）、`operation_request`、`owner_plan`、`owner_plan_digest`、`preset_binding`、`daily_scope_binding`、`listing_resolver_digest`、`price_resolver_digest`、`risk_gate_binding_digest`、`policy_manifest_digest`、`calendar_digest`、`evidence`、`expires_at`、`preview_id` 相关等。
- **还没做完的一步**：把 `proposed_terms` 的完整形状与哪些 digest 是「客户端必须给」还是「服务端自算」读清楚，然后构造一个合法请求真机打一次。**不要瞎凑请求**——凑错只会拿到格式码，验证不了风控是否放行。

## D5 真机取证：`RISK_ROUND_NOT_READY` 已消失，下一道墙是「上市目录等待观测」（2026-12-02 12:4x）

探针 `build/orderpath/probe_preview.py`（只预览、不下单、结束即 PAUSE）在 `aq-e2e-data11` 的 `profile-988bdaf6428f4ff4a920d314dd5d858a` 上跑通，证据 `build/orderpath/preview.json`。

**契约（终于读全了，`coordinator.py:4806-4870 _manual_preview_request_body`）**：`schema` 必须是 `AQN-PAPER-MANUAL-ORDER-PREVIEW-REQUEST/1`；`operation=SUBMIT` 时必带 `command_key`、`account_id`、`expected_ledger_version`（int）、`instrument_id`、`side`（BUY/SELL）、`quantity`（int>0），可选 `limit_price`（字符串金额）与 `phase_id`（CONTINUOUS/OPEN_AUCTION/CLOSE_AUCTION/FIXED_PRICE_MATCH）。`account_id` 与 `expected_ledger_version` **不能猜**——从 `paper.sqlite3` 的 `state(id=1).body` 读，本次是 `paper-account-95e9185a538440549319eee882ea841d` / `version 6`。

**结果**：`PaperApplicationError` 不再是 `MANUAL_ORDER_PREVIEW_REQUEST_INVALID`，也不是 `RISK_ROUND_NOT_READY`，而是
`ApplicationRuntimeError: PAPER_DAILY_LISTING_WAITING_OBSERVATION`（「manual preview owner refused the request」），抛出点 `src/aq_next/runtime.py:10023 preview_manual_order`。

**含义**：日桶轮次（D1）确实把风控轮次那道墙推平了——请求已经走过风控、走到 runtime owner 的「上市目录观测」闸门。下一个要解决的问题变成数据观测，而不是风控口径。

**同时暴露的第二个问题**：同一 profile 这次 `start` 返回 `NOT_READY` + `PAPER_MODEL_ROUTE_NOT_READY`（此前是 `STARTED`），说明该 profile 的 saved model settings 与 account 绑定路由已经不一致——正是我在 `workbench.py` 里修过的 C1 场景在真机复现。**下次跑探针前先核对 `settings.json` 的 quick/deep model 与 `paper-account-config.json` 的 `model_name` 是否一致。**

## D6 待办：上市目录观测闸门（2026-12-02 收尾时的确切状态）

- 复核：`settings.json` 的 `quick/deep_model` 与 `paper-account-config.json` 的 `model_name` **都是 `qwen3-4b-local`**，但 `start` 仍返回 `NOT_READY` + `PAPER_MODEL_ROUTE_NOT_READY` → 说明这条码不只比较这两个字段，还比较每条 `team_role_routes[*].primary.requested_model_id` 或连接摘要（D4 里记的 `public_connection_digest` 不含模型 id，故另有判据）。**下次先读 `PAPER_MODEL_ROUTE_NOT_READY` 的抛出点**，不要靠猜。
- 因为账户起不到 ACTIVE，源刷新不会跑，`PAPER_DAILY_LISTING_WAITING_OBSERVATION` 恒不放行；等待 150 秒的探针已验证无效。
- 结论：顺序必须是 **①修模型路线判据（让 start 回 STARTED）→ ②跑一次源刷新让上市目录观测完成 → ③再打 `preview_manual_order` 探针**。跳过 ① 直接等观测是空转。
- 探针已具备等待能力：`AQ_PROBE_WAIT=<秒>`、`AQ_PROBE_ACCOUNT`、`AQ_PROBE_VERSION` 三个环境变量。
