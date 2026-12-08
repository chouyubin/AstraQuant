# 复用调研 · 模拟撮合与交易引擎（2026-12-02）

> 目的：M2 选 B（CONFIG/5 打通成交）之前，先确认有没有成熟实现可借鉴/复用。
> 每条注明核对日期与来源；未亲自跑过的能力标「未验证」。

## 一、结论先行

**不整包依赖任何一家；借语义、自研撮合，并用 vn.py 的回测引擎做交叉验证。**

理由：我们的账本是「事件流 + 检查点 + 防重复入账 + profile 隔离」形态，真相源是持久化事件而不是内存账户对象。换引擎等于把入账语义推倒重来，风险远大于收益；而撮合规则（部分成交、限价触发、T+1、涨跌停、资金冻结）是行业标准，照抄语义即可。

## 二、逐个评估（2026-12-02 核对）

### vn.py（vnpy/vnpy）——**首选参照**
- 许可证：**MIT**（`pyproject.toml` 的 `license = {text = "MIT"}`），可商用、可闭源分发、可摘代码。来源：<https://github.com/vnpy/vnpy/blob/i18n/pyproject.toml>
- 维护：最近推送 2026-11-11，活跃。来源：<https://api.github.com/repos/vnpy/vnpy>
- 可用部分：订单生命周期状态机、限价/市价撮合、部分成交、冻结资金、跨日结算的语义参照；其 `BacktestingEngine` 可作为**我们撮合结果的交叉验证器**。
- 代价：整包引入会带来 event engine、网关抽象等我们不需要的重量；只读代码、照语义自研最划算。
- 未验证：其 A 股 T+1 / 涨跌停 / 100 股整手的具体实现细节（需读源码确认，不能凭印象）。

### NautilusTrader（nautechsystems/nautilus_trader）——**不采用**
- 许可证：**LGPL-3.0**，且官方有额外的 CLA 与贡献政策。来源：<https://nautilustrader.io/legal/open-source-licensing/>、<https://api.github.com/repos/nautechsystems/nautilus_trader>
- 形态：Rust-native + Python 绑定，事件驱动、确定性回放，工程质量高。
- 不采用原因：LGPL 对「嵌入分发」有义务要求，我们最终要发一个免安装 exe，链条复杂；且 Rust 工具链集成成本大。**可以作为架构思路参考**（它的 deterministic event-driven 与我们事件流账本同构）。

### backtrader（mementum/backtrader）——**不采用**
- 许可证：**GPL-3.0**，来源：<https://api.github.com/repos/mementum/backtrader>
- 维护：最近推送 2024-08-19，事实停更；社区 fork `backtrader2/backtrader` 有零星更新但仍基于 GPL。
- 不采用原因：GPL 传染性与我们闭源分发冲突；撮合模型也偏「按 bar 简化」。

### QUANTAXIS（yutiansut/QUANTAXIS）——**参考账户模型**
- 许可证：**MIT**，来源：<https://opencollective.ecosyste.ms/projects/194875>；星标约 11,259；最近推送 2026-09-18。
- 可用部分：多账户、资金/持仓/委托的建模方式可对照。
- 不采用原因：工程偏重（任务调度、分布式、可视化全栈），引入面太大。

## 三、对我们 M2 的具体建议

1. **撮合自研**，遵守行业语义：限价单按「价格更优才成交」、涨跌停不可成交、T+1 当日买入不可卖、100 股整手、资金先冻结后成交、部分成交保留剩余。
2. **用 vn.py 的 `BacktestingEngine` 做对照**：同一份日线 + 同一套规则，两边跑出相同成交序列才算我们对；这是低成本、高价值的验证手段（MIT 允许）。
3. **不引入任何运行时依赖**：只读源码 + 交叉验证脚本放 `scripts/`，不进产品包。
4. 里程碑：先做「日线级撮合」跑通一笔，再做分钟级；分钟级依赖 IFIND 行（当前恒 `NOT_PROVIDED`，属已知缺口）。

## 四、没核实的部分（明说）

- vn.py 与 QUANTAXIS 的**具体撮合代码**我没有逐行读过，上面只核了许可证、活跃度与定位，属「选型层」结论，不是「实现层」结论。
- 三家的 A 股特有规则（涨跌停、停牌、除权）覆盖度未验证。
- 下一步若要落地，先花半天读 vn.py 的撮合相关源码，再决定照抄哪几段语义。
