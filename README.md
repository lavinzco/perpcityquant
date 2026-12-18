# Perp City 全市场录制

使用 Python 3.12 标准库。到 [开发者页面](https://perp.city/developer) 创建只读数据 Key。PowerShell 7 下运行，密钥仅设在当前会话。

~~~powershell
$env:PERPCITY_API_KEY = Read-Host -MaskInput "Data key"
python recorder.py --once
python recorder.py --interval 5
~~~

每轮按创建时间分页读取主网 /markets，不过滤活跃度，按合约地址去重，再逐个读取详情。新上市市场下一轮自动发现。单市场可选 --ticker ELON-POSTS 或 --address 0x...。同名合约用地址区分。Ctrl+C 停止，再启动会追加，不回补停机期间的行情。

--interval 是两轮开始时间的最小间隔。每进程请求至少相隔 0.55 秒，单页 N 个合约一轮至少约 0.55 × (N+1) 秒，网络延迟和重试会进一步拉长。请留意日志成功数和接收间隔。单合约 404 或连续三次网络错误、429、5xx 会跳过本轮。发现和历史查询的临时错误会持续退避重试。多个进程共用同一密钥可能触发限流。

SQLite 文件 perpcity.sqlite 的 samples 表逐条提交。raw_json 保存详情原文，含 market.description、data_source、模块地址。received_ms 为 UTC Unix 毫秒，source_time 为 live.timestamp，另存索引区块和时间。live 为空时价格保留空值。spot 优先取 live.spot_price，回退到 live.mark_price。fair 是公允标记价，idx 是 live.index_price。列表的旧版 index_price 是平滑值，切勿混用。

## 导出

~~~powershell
python recorder.py --export all.csv --window 30
python recorder.py --ticker ELON-POSTS --history elon_history.csv
python -m unittest -v
~~~

每次使用新文件名。第一条命令离线导出所有合约，也可用 --address 筛选。按接收时间取每个 UTC 已结束分钟的末条，end_utc 为右边界。按合约分别计算 spot / idx - 1 的基差、相对过去 30 分钟的总体标准分和 30 分钟池价对数收益。缺整分钟或无效价格会重置窗口，零方差不算标准分。若一轮超过一分钟，滚动指标可能一直为空。重复快照保留，研究前检查数据新鲜度和时钟。

第二条命令需密钥，按 ticker 分页拉取历史，保留原始观测 raw_value、index_x96、解码指数和来源 origin。区分 chain 和回填或模拟数据。历史时间戳不能证明当时何时收到数据，历史指数也不能还原历史成交价。检查市场描述和来源，再对齐原始值与链上指数，验证窗口、平滑和延迟。ELON-POSTS 的计数范围尚未核实。

## 资金费研究

[资金费说明](https://docs.perp.city/funding) 描述每份每日金额等于标记价与指数的 10 分钟 TWAP 之差，按秒累计。[OpenAPI](https://bot-api.perp.city/openapi.json) 的 MarketResponse 描述资金费使用 EMA 标记价。[SDK](https://docs.perp.city/sdk/query-data) 支持读取各市场的 funding 模块和 EMA 窗口。

- funding_usd 为每份每天美元金额，正值多付空收。funding_rate 是每日小数比例，0.01 表示 1%。缺值不当作零。
- ema_gap = ema_mark - ema_index，ema_basis = ema_gap / ema_index。funding_usd_minus_ema_gap 用于核对实际金额与 EMA 差的偏离。按合约、模块和窗口分组，先排除异步更新和陈旧数据。
- 在相近初始基差、流动性和动量下比较不同费率组未来的池价、指数与基差变化。单独报告由指数追赶造成的收敛。回测用信号之后的可执行报价，按实际时间积分资金费，计入交易费及冲击。快照无法还原逐笔执行。

接口说明见 [Bot API](https://docs.perp.city/bot-api)。
