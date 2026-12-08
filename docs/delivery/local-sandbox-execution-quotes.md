# 本地沙盒桌面盘口接入

桌面本地沙盒支持从当前账户 profile 读取已获准用于模拟撮合的 A 股买一、卖一盘口。接入需要一个具备此用途权利的行情源，以及能把实际行情持续导出为 JSON 的本地终端或导出程序。

## 使用 MiniQMT 发布盘口

下载桌面沙盒提供的 `miniqmt_execution_quotes.py`，用装有券商配套 `xtquant` 的 Python 3.8 或更新版本运行。先启动并登录已开通实时行情的 MiniQMT，确认终端能看到指定股票的实时报价。脚本通过 `xtdata.get_full_tick` 读取 MiniQMT 最新行情；市场数据许可需由账户操作者确认。 [迅投 XtData 行情模块](https://dict.thinktrader.net/nativeApi/xtdata.html)

在 PowerShell 中进入下载目录，将下面的路径改为当前 QuantVista profile。用券商或数据提供方确认 `bidVol` 和 `askVol` 的单位，股数用 `SHARE`，每手 100 股用 `LOT_100`。`--symbols` 可填写多只 A 股普通股票，用空格分隔。

```powershell
python .\miniqmt_execution_quotes.py --profile '<当前 QuantVista profile 路径>' authorize --symbols 002023.SZ --quantity-unit SHARE --confirm-market-data-license
python .\miniqmt_execution_quotes.py --profile '<当前 QuantVista profile 路径>' run
```

脚本每秒读取最新盘口。仅使用源时间戳，股票状态为连续交易且盘口同日同盘、未超过 60 秒时才发布。缺失、断流、停牌或无有效深度时，先前发布的对应盘口会被撤回。相同源时间与盘口沿用同一标识。具体账户的数据权利、覆盖与正常交易时段的推送效果须在该账户上核实。 [迅投股票行情字段](https://dict.thinktrader.net/dictionary/stock.html)

在另一个窗口运行以下命令撤销授权。旧发布进程发现授权变更后退出，重新授权后需要重新运行发布器。只按 Ctrl+C 会退出发布器，已发布盘口仍按原新鲜度到期。

```powershell
python .\miniqmt_execution_quotes.py --profile '<当前 QuantVista profile 路径>' revoke
```

## 接入其他已有授权的本地发布程序

1. 在当前 profile 下创建 `local-sandbox-paper/execution-quotes/snapshots/`。限制这个目录的写入权限，只向当前账户和获信任的本地行情写入程序开放。行情写入程序只需写入 `snapshots/`。
2. 核对行情合同或提供方授权确实涵盖本地模拟撮合后，由账户操作者在 `local-sandbox-paper/execution-quotes/authorization.json` 保存以下配置。`source` 必须替换成实际提供方的稳定来源标识，大小写需与快照一致。

   ```json
   {"version": 1, "source": "YOUR_LICENSED_FEED", "sandbox_execution_authorized": true}
   ```

3. 让行情写入程序在 `snapshots/` 下为每只覆盖证券写入 `<六位代码>.<SH|SZ|BJ>.json`，例如 `002023.SZ.json`。将完整 JSON 写入同目录临时文件后原子替换目标文件。授权文件也使用原子替换。两个文件均使用无 BOM 的 UTF-8，单文件上限 8192 字节。以下示例展示快照结构，接入时各字段取实际盘口值。

   ```json
   {
     "symbol": "002023.SZ",
     "source": "YOUR_LICENSED_FEED",
     "kind": "ORDER_BOOK",
     "price_unit": "CNY",
     "quantity_unit": "SHARE",
     "adjustment_mode": "RAW",
     "as_of": "2026-12-04T10:00:00+08:00",
     "trade_date": "2026-12-04",
     "session": "CONTINUOUS_AM",
     "observation_id": "002023.SZ-20261204-100000-123456",
     "bid": {"price": "7.99", "available_quantity": 200},
     "ask": {"price": "8.01", "available_quantity": 300}
   }
   ```

`as_of` 使用源行情的实际观测时间和时区偏移。同一条行情重发时继续使用原时间和 `observation_id`，新快照使用新的标识。`session` 取 `CONTINUOUS_AM` 或 `CONTINUOUS_PM`。缺少一侧时省略该字段或者填 `null`，至少保留一侧。盘口数量是该档可用的股数，行情以手计量时，应按该源单位定义正确换算。最近成交价、分钟线、累计成交量和 HTTP 委托字段均不能提供盘口证据。

桌面在沙盒启用且有挂单或启用自动盯盘时读取最新盘口。只在交易日的连续竞价时段使用当日同一时段、截至撮合时不超过 60 秒且时间未超前的快照。买入使用卖一，卖出使用买一，成交仍受委托限价和账本撮合规则约束。无有效盘口时，挂单等待有效行情。策略观察继续走原行情路径。

将 `sandbox_execution_authorized` 设为 `false` 可停止接收后续本地快照。授权文件每次读取快照时重新读取。文件开关记录的是账户操作者的许可确认，实际使用权由行情合同或提供方决定。该接口由本机目录权限划定信任边界，软件无法独立认证文件的发布者。接入只用于该 profile 下的本地沙盒模拟账本。
