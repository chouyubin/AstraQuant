# QuantVista v4.0.3 (2026-12-12)

源码基线 `309fbd8a2d8a60cfd02cb3296fc5f7c4409e4679`，分支 `qa/local-sandbox-paper-9e16405`。本版从前次公开快照 `88699fec` 对应的 `fa665f8` 基线演进。安装包源自工作区构建（`WORKSPACE`），源码对应关系以发布源清单为准。用户验收状态为 **NOT_READY**。

## 版本变化

- **v4.0.0**　整合研究调度、策略预设、微信交互和工作台，支持从研究任务跟踪到模拟执行回执。
- **v4.0.1**　修复微信要求对全部自选自主分配预算时的买入路由。
- **v4.0.2**　完善短句与多轮指令、目标子集和总预算解析，支持只读查询派发进度及冷却期应急拦截。
- **v4.0.3**　修复覆装白名单、退出一致性、授权和数量校验、重复写入与微信分段顺序，完善双色工作台、Pointer 拖拽和分栏恢复。

## 构建与核验

| 制品字段 | 值 |
| --- | --- |
| Windows x64 安装包 | `QuantVista-v4.0.3-20261212T123930404Z-e46c104a-Setup-x64.exe` |
| 字节数 | 89422063 |
| SHA256 | `ef3d27b239e80884cb1cf2df1e78312be4ee1f1c23b428ec48b5aceb9e16c5bc` |
| 便携版构建 ID | `20261212T123930404Z-e46c104a` |
| SOURCE_MANIFEST_SHA256 | `d668223a788aec8497705ae0523c98a13e196ed05b4319ca65d72c45796f9711` |

根据发布核验记录，L1–L3 通过。

- **L1**　阿里 `open-code-review` 与 GPT-6.3-Astra 联合审查，四轨各三轮（high → medium → low）。末轮 **4/4 PASS**，P0、P1、P2 均为 0。
- **L2**　Python 29 套汇总 **684/684 + 13 subtests**。首跑通过 683 项，修复全量自选的万股数量冲突后，定向复跑两套，136/136 通过。汇总未重复计数，修复后未全量重跑，排除既有用例 `test_filled_rule_budget_uses_actual_notional_plus_real_fees`。 Node UI 13/13，TypeScript 严格检查 0 error，Vite 11/11 个离线文件逐字节一致。Live Edge（隔离服务、无头浏览器、1440×900）0 console error、0 HTTP error。
- **L3**　569/569 个发布源文件与构建清单匹配。v4.0.2 → v4.0.3 隔离升级门禁 PASS，覆盖 `sandbox`（5 文件）和 `assembled`（12 文件）。

L4 Windows 覆装冷开、L5 近期真实行情回放及盘中自动模拟、L6 真手机微信自然运行均未验收。详见[当前状态](docs/handoff/CURRENT_STATE.md)和[验收清单](docs/handoff/NEXT_STEPS.md)。

仅模拟盘。`broker_enabled=False`、`live_enabled=False`，真实券商入口保持 `BROKER_LOCKED`。行情来源、时效或使用资格缺失时保留未知或明确失败。模型不能绕过资金、持仓、订单、暂停和账本一致性检查。不做旧时点 PIT 重建或历史多区间回测优化。

## 快照范围

本分支是经过筛选与脱敏的源码快照，不包含完整 Git 历史。排除清单、公开脱敏文档及 2026-12-08 历史制品引用见 [RELEASE-INDEX.json](RELEASE-INDEX.json)。`local_inventory` 沿用上次盘点，历史记录不代表本次附件。下载后请按 Release 附件 `SHA256SUMS.txt` 校验安装包。
