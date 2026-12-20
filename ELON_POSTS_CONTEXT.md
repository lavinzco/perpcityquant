# ELON-POSTS 实盘 Python 脚本开发上下文

目标是在现有 Linux 服务器上完成一个单文件 Python 程序 `elon_live.py`，只做 Perp City 的 `ELON-POSTS`（仅做多）。第一阶段优先完成只读检查、真实报价及双边成本验证，再验证从确认开仓、持仓管理、查仓到平仓对账的完整流程。默认只读/模拟，显式开启 `--live` 且经用户确认才允许发单。当前任务是沉淀开发上下文，尚未授权实盘发单。

## 先解决的三个问题

1. **交易权限与钱包隔离**。现有 `PERPCITY_API_KEY` 是只读数据密钥，不能用于交易。必须使用 `npx -y @strobelabs/perpcity-cli login`（需 Node.js 22+）配对独立交易密钥，并用 `npx -y @strobelabs/perpcity-cli whoami` 确认 `trading_status` 为 `bound`、`can_trade` 为 `true`，且若设置了 `approved_markets` 必须包含 `ELON-POSTS`。Bot 交易不赞助 gas，交易钱包需在 Arbitrum One 备有少量 USDC 与 ETH。不要覆盖录制服务的 `.env`，不向聊天、代码、命令行参数或日志粘贴密钥；脚本统一从 `PERPCITY_TRADING_KEY` 读取独立凭证。
2. **已有持仓与单仓隔离**。启动前和发单前核对 `GET /me/positions?perp_address=0x1dbfa6c12f242ed8c43f1ba4ac20f7f7f72ae621&is_open=true`。若账户已存在非本脚本管理的 `ELON-POSTS` 持仓或未决执行，禁止开新仓。建议与手动仓分离或先清空后再启实盘。
3. **成本与延迟验证**。`ELON-POSTS` 样本量小（19 批）且外部领先时间短（中位仅 13.5 秒），不能把单帖预期增量或 `elon_cost.py` 静态估算直接当作可赚净收益。必须先用 `--quote-only` 调用真实 `POST /trade/quote` 实测费率、冲击、最小保证金与规模上限。实盘保证金、杠杆、滑点上限、最大可接受双边成本、单笔及当日亏损限额、允许交易次数和自动退出方案均需由用户明确指定。

## 已有环境与复用参考

- 本地 `D:\quant\perpcityquant`，服务器 `77.90.3.209` 的 `/root/perpcityquant`，Python `.venv/bin/python`（3.12 标准库，零外部依赖）。部分文件仅在本地或服务器，拉取时按单文件检出，避免覆盖服务器现有录制与验证程序。
- Arbitrum One 主网 chain ID `42161`。`ELON-POSTS` 合约地址 `0x1dbfa6c12f242ed8c43f1ba4ac20f7f7f72ae621`。每次启动通过 `GET /markets/{perp_address}` 重新核对 `ticker == "ELON-POSTS"`、合约地址和授权范围。
- `perpcityquant.service` 运行 `focus.py`，重点行情约 5 秒一次，XTracker（`https://xtracker.polymarket.com/api/users/elonmusk/posts?platform=X&startDate=...`）每轮完成后约 15 秒一次。不要停服务、修改 `perpcity.sqlite` 或干扰 `perpcity-magneto-trial.service`。
- 同机以 SQLite URI `mode=ro` 短查询 `perpcity.sqlite`；交易脚本另建 `elon_live.sqlite` 与 `elon_live.log` 持久化信号、去重帖子 ID、报价、下单意图、幂等键、执行 ID、仓位、退出截止时间和盈亏。避免在数据库事务中发起网络请求。
- 可直接参考现有代码：
  - `elon_paper.py`：现有只读事件研究与实时模拟逻辑（批次聚合、时效检查、`priced_in` 检查、基差/资金费过滤、退出条件）。
  - `elon_cost.py`：链上单段流动性静态成本参考（仅作对照，不替代 `/trade/quote`）。
  - `magneto_live.py`：已验证的 Bot API 客户端、`/trade/quote` 真实字段解析、幂等键落盘、504/超时对账与重启恢复框架。

## 读取信号与过滤规则

`ELON-POSTS` 指数定义为纽约时间（`America/New_York`，注意夏令时）周五 12:00 至下周五 12:00 预计 Elon Musk 在 X 全周发帖总数（单位：条）。`observations` 表中 `event_id` 为平台帖子 ID（`platformId`），`event_ms` 为发帖时间（`createdAt`），`imported_ms` 为 XTracker 入库时间（`importedAt`），`seen_ms` 为本机首次读完时间。必须按 `seen_ms` 判断当时是否可知。查询示意如下：

~~~sql
SELECT seen_ms, count(*) AS posts, min(imported_ms) AS min_imported,
       min(event_ms) AS min_created, group_concat(event_id, ',') AS event_ids
FROM observations
WHERE ticker='ELON-POSTS' AND bootstrap=0 AND seen_ms>:after_seen_ms
GROUP BY seen_ms ORDER BY seen_ms ASC;

SELECT f.received_ms, s.spot, s.idx, s.funding_rate, s.funding_usd,
       s.fair, s.liquidity, s.source_time, s.indexed_at
FROM focus_ticks f JOIN samples s ON s.id=f.sample_id AND f.address=s.address
WHERE f.ticker='ELON-POSTS' AND f.address=:address AND f.received_ms<=:seen_ms
ORDER BY f.received_ms DESC LIMIT 1;
~~~

- **仅做多（Long-only）**，同 `seen_ms` 批次合并为一次信号，持久化全部 `event_id` 防止重启重复下单。拒绝 `bootstrap != 0`、启动前旧信号、以及上游 `polls` 断更期间的信号。
- **帖子时效校验**（沿用 `elon_paper.py`）：必须满足 `created <= imported <= seen`，`seen - imported <= 60000`（60 秒），`seen - created <= 600000`（10 分钟），且行情/墙钟距 `seen_ms` 不超过 15 秒（`MAX_GAP = 15000`）。另用 `GET /time` 检查本机时钟偏差。
- **防已消化（`priced_in`）校验**：取 `imported_ms` 之前最近一条有效指数快照（距 `imported_ms` 不超过 15 秒）；若从 `imported_ms` 到当前已有快照指数上跳超过 `0.5` 点，判定预期已被预言机/市场消化，拒绝开仓。
- **保守基差 + Funding 过滤**：做多要求 `spot < idx`（池价折价）且 `funding_rate < 0`、`funding_usd < 0`（当前多头收资金费）。缺值或无效值不交易。`funding_rate` 为每日小数比例，`funding_usd` 为每份每天美元数（正值多付空收）；该筛选仅反映信号时刻方向有利，不保证持仓期间持续收息。
- **发单前实时复核**：向 `GET /markets/{perp_address}` 拉取最新实时行情（勿用列表旧版 `index_price`），再次确认 `spot < idx`、`funding_rate < 0` 且指数尚未上跳消化，再请求 `POST /trade/quote`。
- **换周保护**：纽约时间周五 12:00 前后存在周界切换，当前尚未验证跨周行为，建议在周界前后窗口（如前后各 15–30 分钟）禁止新开仓。

## 交易流程与真实报价字段

主网 `https://bot-api.perp.city`，`X-API-Key` 请求头，固定官方主机并拒绝重定向。开发与维护以 [当前 OpenAPI](https://bot-api.perp.city/openapi.json) 为准。

1. **优先实现 `--check` 与 `--quote-only`**：核对 `GET /time`、`GET /me`、`GET /markets/{perp_address}`、`GET /me/positions`、`GET /trade/executions` 与本地录制库新鲜度。
2. **真实报价解析（已由 MAGNETO 实测验证的 `/trade/quote` 字段）**：
   - 请求体：`{perp_address, is_long: true, margin, leverage, slippage_pct}`（`margin` 为 USDC 保证金，非名义规模）。
   - 实际返回核心字段：`simulation`（需为 `"ok"`）、`would_revert`（需为 `null`）、`exceeds_liquidity`（需为 `false`）、`fee_rate`（单边小数费率，如 `0.0051` = 51 bp）、`fill_price`、`effective_fill_price`、`usd_delta`、`effective_usd_delta`（6 位精度 USDC，两者绝对差 `/ 1e6` 为精确开仓费）、`perp_delta`（6 位精度份数）、`min_margin`、`max_margin`、`max_notional`、`price_impact_bound`、`amt1_limit`。
   - 校验通过条件：模拟成功、无 `would_revert`、未超流动性、在 `min_margin` / `max_margin` / `max_notional` 边界内，且估算双边成本（`2 × fee_bp + 2 × impact_bp`，不含 gas 与 utilization fee）不超过 `--max-cost-bp`。退出成本只能保守估计，发单前展示双边成本明细与最坏损失假设。
3. **首版仅做 `--live --once`**：用户明确确认方向、保证金、杠杆、成本上限与自动退出方案后才发单；确认超时（如 > 15 秒）必须重新拉取行情并重新报价。`POST /trade/open` 和 `POST /trade/close` 每个独立意图各有唯一 `Idempotency-Key` 且**发送前落盘**。遇到网络超时或 `504` 先查 `/trade/executions` 和 `/me/positions`，禁止换新键重发同一意图。平仓必须用实际 `position_id` 调 `POST /trade/close`，不得反向开仓替代。
4. **持仓管理与退出**：
   - 默认到期退出 `seen_ms + 300000`（5 分钟）；触发单笔止损（`--max-loss-usdc`）优先退出；可配置是否启用 `elon_paper.py` 的 `funding_flip`（资金费转正）或 `converged`（`spot >= idx`）提前止盈/退出条件。
   - **持仓期间即使 XTracker 或录制库断更，仍必须依靠本机时钟和 `/me/positions` 继续执行退出**。
   - 平仓失败、状态不明、重启或断网时阻断新开仓，持续对账并告警；保留 `--close-position <POS_ID>` 人工平仓路径；正常结束前确认仓位已清零，并以实际持仓/权益变化核算净损益。
5. **测试覆盖**：单元测试必须覆盖帖子重复、延迟/旧帖、`priced_in` 已消化、基差/资金费过滤、报价被拒（`would_revert` / `exceeds_liquidity` / 超成本上限）、开仓超时后已成交对账、重启恢复持仓退出、退出失败阻断新开仓。绝不为验证代码自动发送真实测试单。

## 合规放量交易设计原则

本脚本以**合规、真实市场敞口前提下提高有效交易量并控制单位磨损（每 1,000 USDC 交易量的净成本）**为目标，严禁自成交、多账户对倒或无经济意义的秒开秒平虚假刷量：

- **真实信号驱动**：每笔交易必须由真实市场事件或结构性折价触发，支持两档策略配置（`--profile`）：
  1. `strict`（保守档）：仅在 XTracker 新帖未消化（`not priced_in`）且 `spot < idx` 且 `funding_rate < 0`、`funding_usd < 0` 时做多。
  2. `volume`（合规放量档）：① XTracker 新帖未消化且（`spot < idx` 或 `funding_rate < 0` 至少满足一项）；② 可选开启 `--enable-basis-carry`：无新帖时当池价相对指数存在足够折价（`basis_discount_bp >= --min-basis-bp`）且 `funding_rate < 0`、`funding_usd < 0` 时做多，赚取基差收敛与资金费以对冲手续费磨损。
- **真实持仓与冷却约束**：强制最短持仓时间（`--min-hold-sec`，默认 60 秒，仅止损可提前触发）与平仓后冷却期（`--cooldown-sec`，默认 60 秒），保证每笔交易均承担真实市场波动与资金费敞口；满足 `min-hold-sec` 后，若基差收敛（`spot >= idx`）或资金费转正（`funding_flip`）可提前止盈释放单仓，提高资金周转。
- **规模甜蜜点**：通过 `--quote-only --quote-sizes 10,25,50,100` 阶梯实测不同名义规模的 `fee_rate`、冲击、`max_notional` 和“每 1,000 USDC 交易量估算成本”，在冲击陡增前的区间选择合理的 `margin × leverage`。
- **分级自动化与硬熔断**：默认首单交互确认（`--once`）；链路验证通过后可显式开启 `--auto` 自动执行，但始终受 `--daily-loss-limit`、`--max-trades`、`--max-cost-bp`、`--max-loss-usdc` 与换周禁开仓窗口硬约束保护。

## 研究证据与限制

- 2026-12-20 同步样本（约 16 小时 40 分钟，见 `research_20261220/report.md`）：排除补录后 Elon 共 34 帖，发帖至 XTracker 入库中位 116.9 秒，入库至本机首次收到中位 25.8 秒。合并同批/临近导入帖子后 19 批中 18 批在导入后 150 秒内匹配到首次大于 0.5 点的指数上跳，其中 17 批先看到帖子，**领先中位 13.5 秒**。时间关联不能证明因果。
- 大于 0.5 点的跳升后 5 分钟内，26 个完整窗口中 13 次发生池价变化，首次变化 10 次向上（窗口可重叠）。指数 628 次变动全部落在 `1/10080` 数值网格上；单帖增量近似 `2 − 本周已过比例`，另有分钟级自然漂移，多帖批次可能分多次上跳。
- **核心限制与风险**：
  1. **领先窗口极短**：中位仅 13.5 秒（远短于 MAGNETO 的 58.7 秒），XTracker 15 秒轮询间隔、链上确认延迟以及首版人工交互确认耗时都可能覆盖整个领先窗口。首版人工确认用于验证全链路与真实成交成本，不代表最终低延迟收益表现。
  2. **样本与规则未完备**：现有研究不足 1 天（仅 19 批），尚未覆盖完整一周、纽约时间周五 12:00 换周行为，也未完全确认普通回复、转发与删帖在 Perp City 预言机中的最终口径。
  3. **真实成本尚待实测**：参考同日 MAGNETO 10 USDC 档真实报价（单边 `fee_rate = 51 bp`、双边基础成本约 111.6 bp 不含 gas），`ELON-POSTS` 的真实费率、滑点与流动性深度必须先通过 `--quote-only` 实测确认，再决定是否实盘及仓位规模。
