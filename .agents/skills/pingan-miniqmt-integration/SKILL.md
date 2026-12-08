---
name: pingan-miniqmt-integration
description: 评审平安 MiniQMT 接口、模拟柜台、断线恢复或委托对账时，核对权限、备注映射及柜台回报。
---

- [ ] 先读 `docs/delivery/pingan-local-acceptance-20261206.md` 中的历史阻断和证据级别；另行记录平安提供的客户端、权限、仿真账号及版本。行情从 xtdata 获取，核对 `src/aq_next/static/assets/miniqmt_execution_quotes.py.txt` 的代码、时间、数量单位和档位。
- [ ] 生产默认绑定见 `src/aq_next/execution/broker.py`。在隔离测试中显式构造 `src/aq_next/execution/pingan_miniqmt_adapter.py` 的适配器与本地网关。实机验收需指定对应环境的 userdata_mini、独占 session_id；注册 XtQuantTraderCallback、启动 XtQuantTrader、连接并订阅指定账户。断线立即暂停新委托，重连后先重订阅、全量对账再放行。[迅投交易模块](https://dict.thinktrader.net/nativeApi/xttrader.html)
- [ ] 在调用柜台前记录账户、唯一 command_key、证券、方向、股数和限价。用 order_remark 往返关联 broker_order_id；相同条款可重放，条款冲突显式拒绝。极简备注最长 24 个英文字符，边界拒绝超长；响应超时用原备注对账。[迅投备注限制](https://dict.thinktrader.net/nativeApi/question_function.html)
- [ ] 分别覆盖本地预留、发送中、已报、部成、全成、撤单中、已撤、部撤、废单及过期。测试顺序颠倒、重复成交回报和提交响应丢失；以成交编号核对增量。撤单期间继续接收成交，终态以柜台回报为准。
- [ ] 启动和断线后查询资产、总持与可卖、委托、成交，按账户与柜台编号核对。保留平安 App 手工单及差额；区分缺项、零值和未知发送结果。对账冲突留存双方证据，恢复前由操作者处理。
- [ ] 实施程序化交易须先报告后交易，核验券商确认。上海高频认定包括单账户每秒申报与撤单合计达到 300 笔或全日达到 20,000 笔；项目本地默认合计每秒 5 笔、每日 500 笔。核对报单和撤单共用计数，重启仍计数。[证监会规定](https://www.sse.com.cn/home/component/news/c/c_20240515_10756054.shtml) [交易所认定口径](https://star.sse.com.cn/aboutus/mediacenter/hotandd/c/c_20250403_10776805.shtml)
