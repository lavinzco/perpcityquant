# Perp City 主网行情录制

Python 3.12 标准库。到 [开发者页面](https://perp.city/developer) 创建只读数据 Key。PowerShell 7 下运行以下命令，密钥只在当前会话设置。

~~~powershell
$env:PERPCITY_API_KEY = Read-Host -MaskInput "Data key"
python recorder.py --once
python recorder.py --interval 5
~~~

默认查询 ELON-POSTS，按 ticker 或 symbol 精确匹配。首次运行请核对打印的地址。多个合约同名时需传入 --address 0x...，此选项直接选取合约，忽略 ticker。Ctrl+C 停止，再启动会追加，不补录停机期间的数据。网络错误、429 和 5xx 自动退避。鉴权失败直接退出。

每次 GET /markets/{perp_address} 追加一条 samples 到 perpcity.sqlite。保留 raw_json、接收时间 received_ms（UTC Unix 毫秒）、live.timestamp、索引区块和索引时间。价格和数量按原字符串保存。spot 优先用 spot_price，缺失时采用旧 mark_price。fair 是 fair_mark_price，idx 是 index_price。funding_usd 为每份每日美元金额，funding_rate 为每日比例。live 为空时保留空值，持续为空应检查合约和接口。参见 [Bot API](https://docs.perp.city/bot-api) 和 [字段定义](https://bot-api.perp.city/openapi.json)。

另开终端在同一目录导出已结束分钟，每次使用新文件名。数据库内有多个市场时加 --address。

~~~powershell
python recorder.py --export elon.csv --window 30
python -m unittest -v
~~~

每分钟按接收时间取最后一条，end_utc 是右边界。basis = spot / idx - 1。basis_z_30m 使用此前 30 个连续分钟的基差均值和总体标准差，零方差留空。log_return_30m = ln(spot_t / spot_t-30)。缺分钟或价格无效会重置窗口。首个分钟可能只覆盖部分时间。

重复快照也会保存。研究前检查 source_time、indexed_at 和本机时钟，区分陈旧报价与真实横盘。采样无法还原逐笔成交、分钟内高低点或实际成交价。信号在分钟结束后才可用，回测应单独模拟后续执行、冲击、手续费和持仓期间资金费。
