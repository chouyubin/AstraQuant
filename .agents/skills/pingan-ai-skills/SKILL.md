---
name: pingan-ai-skills
description: 修改平安证券七项行情与投研查询、设置页接入、微信直查或多角色资料补充时，用于复核接口、凭据、配额和行情资格。
---

## 从用户问题选择接口

入口是 `src/aq_next/data/pingan_skill_client.py` 的 `PingAnSkillClient`。驻留映射、标签和参数校验见 `src/aq_next/data/pingan_skill_contracts.py`。

| 平安 Skill | 客户端方法 | 核验重点 |
|---|---|---|
| 行情 | query_quotes、query_sector、query_sector_stocks、query_fundflow、query_kline | 600519.SH 对应 SH600519，指数和 PA 板块代码保留。批量行情、资金每批最多 5 只，保留未找到代码；日 K 最多 180 根。 |
| 资讯 | search_news | 记录的 content 可能嵌套 JSON，按真实标题、日期与来源展示。 |
| 研报 | search_research_reports | 读 `src/aq_next/static/integrations/pingan-skill/label_value_ids`；先按标签查，过滤后无有效记录再查全库。 |
| 热股 | query_hot_stocks | 区分热搜、加自选、浏览和飙升榜，保留排序；关注度与持仓属于不同指标。 |
| 场内 ETF | filter_etfs | 核对 fields、wheres、运算符、排序及各字段单位；股息率与估值分位单位不同。 |
| 股友圈 | query_guyouquan | search_circle、hot_posts 按问题查，hot_holdings 需要圈子编号。重名时提示用户选定圈子。 |
| 公募基金 | filter_mutual_funds | rank 指定排序指标，special 指定热销、人气或定投；与场内 ETF 分开。 |

## 修改前后检查

- [ ] 凭据入口位于「设置 → 行情来源 → 平安证券 AI Skill」。`src/aq_next/data/source_settings.py` 经活动 profile lease 访问现有 data-sources.dpapi。密码留空保留，显式清除后检查已保存配置应提示缺少 Key。响应、日志和设置视图均不得带出用户 Key。
- [ ] 独立客户端按已保存 Key、显式参数、PINGAN_SKILL_APIKEY 的顺序解析。自动研究增强仅使用当前 profile 已保存的 Key，并遵守联网开关。Dify 的官方配套鉴权头仅发给固定的生产检索地址。用户获取自己的 API Key 可访问[平安 AI Skill 平台](https://stock.pingan.com/huodong/aiskill/skillPage/index.html#/)。
- [ ] 行情缓存 15 秒，板块与资金流 60 秒，其他查询 300 秒；以凭据和请求区分缓存。保存配置探测绕过正常缓存，仍遵守限频冷却与上海自然日配额。离线测试注入 transport，覆盖拒绝访问、限频、缺字段和空召回。
- [ ] `src/aq_next/sandbox_dispatch_actions.py` 的桌面/微信直查和 `src/aq_next/sandbox_multi_agent.py` 的研究上下文只接收展示数据。行情标注 RESEARCH_INPUT_ONLY、execution_evidence=False；没有五档价格、可成交深度及柜台回报。证券研究请求只需发送标的或主题。
- [ ] 若修改静态映射，同步 `packaging/release-sources.json` 并实际运行 `packaging/freeze_source.py` 的工作树来源及密钥检查。标签字典保留官方无扩展名格式并参加文本扫描。
