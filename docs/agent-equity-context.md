# GPT 股票趋势数据接入

当前明细为 1.3。价格口径与榜外跟踪见[第八版](stock-adjustments-v8.md)。选股、信号与对照见[股票策略第七版](stock-strategy-v7.md)。

先看 `focus_risks` 的覆盖、`signals` 的 `new_tags` 和 `themes_5s`。没有可比前期时，`change=unknown`。跨市场同主题需核对业务与上市主体。周月报告中这些字段仍描述最近完成的收盘，不代表整周或整月都成立。

从 `jaydu08/Trade_db` 的 `agent-data` 分支读取主文件。主文件的 `equity_context.markets` 提供快速摘要，完整数据在同一次提交的 `equity_context.path`。不要用不同日期的明细兜底。

| 报告 | 主文件，从 agent/v1 起 | 对应明细，从 agent/v1 起 | 收益口径 |
|---|---|---|---|
| 日报 | history/YYYY-MM-DD.json | equity_context/history/YYYY-MM-DD.json | 相邻两个完整交易日收盘 |
| 周报 | weekly/YYYY-MM-DD.json | equity_context/weekly/YYYY-MM-DD.json | 最近完整收盘回溯 7 个自然日 |
| 月报 | monthly/YYYY-MM-DD.json | equity_context/monthly/YYYY-MM-DD.json | 最近完整收盘回溯 30 个自然日 |

日报也可以从 `agent/v1/latest.json` 开始查找，先确认归档日期。周、月基准日遇休市取之前的交易日。各市场使用当地已完成的交易日，月末早间不含当天尚未收盘的行情。收市后的非交易日重复出现同一交易日信号，不能据此断言再次触发。

## 可加入 GPT 定时任务的文字

> 读取本期主快照后，在相同的 agent-data 分支跟随 equity_context.path 读取股票趋势明细。核对 parent_snapshot_id 对应主文件 snapshot_id，并核对报告日期、周期和各市场交易日。请区分行业共振与个股相对走强。结合上涨家数、样本数、行业涨幅中位数、个股相对同行的超额百分点和慢趋势分组，优先分析同板块多股走强、逆板块走强或走弱，以及关注标的的异常变化。用独立新闻和公告查证原因。缺少可比同行时说明限制，不自行填零。验证结果不必写进正文，只有影响结论的缺口才放文末。

## 明细字段

- `markets.CN`、`markets.HK`、`markets.US` 分别列出 `session_date`、`baseline_date`、有效样本数 `valid`、行业已知数 `classified`、有可比同行的数量 `peer_comparable`。实际覆盖范围是 Trend 候选池。当 `price_basis=qfq` 时，历史收益以窗口结束日为锚点前复权，缺少同日因子的记录退出排名。行情商直接提供的当日涨跌幅单独标记 `provider_session_return`。
- `sector_resonance` 列出所有达标行业。至少 5 只同窗样本，过半上涨，组内中位数同时超过零和同市场样本中位数。网页及主摘要只展示前三。`sector_statistics` 同时保留未达标组及上涨、下跌家数。未分类股票仍参加市场中位数计算。
- `by_symbol` 按规范化的上市证券代码索引，港股保留五位，美股只移除已验证的 105、106、107 前缀，保留类别股后缀。内容覆盖收盘上涨榜前 100、报告候选与关注清单中可匹配的股票、各组慢趋势展示标的和相对同行两端各最多 10 只。不会公开整个底层私有研究池。
- `return_pct` 是该证券在本期窗口的价格涨跌幅。`sector_excess_pp` 是该涨跌幅减去行业中位数，单位为百分点。`sector_percentile` 为组内百分位，使用并列中位秩。1.2 从比较样本中剔除个股自身，保留下跌股和平盘股。缺行业或剩余同行不足 5 只则没有可用同行差值。早期明细以 `methodology.peer_includes_self` 为准。`peer_leaders` 和 `peer_laggards` 分别按超额正、负两端取样，跑赢同行仍可能绝对下跌。
- `report_match` 为 `aligned` 时可与主文件异动联合解读。发生行情差异时单独使用明细的收盘序列，不能把两套收益拼接。`null` 表示该证券没有对应的主榜涨跌记录。主文件原有 `relative_strength_pct` 仍然是相对市场的指标。
- `slow_trend` 读取同交易日首次冻结的信号。`steady`、`jump`、`swing` 分别展示稳步组、跳涨组、高波动组，每组最多 10 只。`eligible` 是各组实际达标总数。20 日和 60 日收益按自然日，均线和回撤按交易日。`industry_percentile` 是慢趋势两个窗口的行业分位均值，与报告窗口的 `sector_percentile` 分开。第七版 `institution_scored` 为 false，持仓数据仅作背景。
- 某市场缺少当期冻结记录或晚于截止时间时返回 `quality=missing` 和原因，不拿实时数据回填。覆盖不足时为 `partial`，请按可用字段分析。
- 超过文件预算时优先保留正式排行和链接。主快照可能只保留部分排除样例，原本将列出的完整样例保存在明细的 `excluded_samples`。极端情况下原证券与 ETF 扩展会随同一次提交转入明细的 `market_extensions`，主文件留下 `detail_in`。主快照可省略摘要，仍按 `path` 进入明细。
- `equity_context/preview/` 下文件是单独试读数据，`parent_snapshot_id` 为空。仅用于了解格式和当前窗口，不是任何已冻结报告的配套明细。

## 1.1 的三市场研究字段

主文件的归档日期、截止时间、市场口径和关联校验不变。原历史文件保持原样。1.1 增加以下字段，旧版如果缺少这些字段，只使用已有证据。详细方法及同窗对照见 [股票策略第五版](stock-strategy-v5.md)。

| 明细的市场内路径 | 解释 |
|---|---|
| rotation.groups | 当期与前一期相同成分。按上涨占比和相对同池中位数的变化跟踪行业。与全体当期 sector_resonance 分母可能不同 |
| relative_patterns | 同行领涨、掉队、逆行业走强或弱市抗跌的观察线索，各取最多 5 只。最后一类以同池中位数为基准 |
| by_symbol.代码.business_context | 已有行业、细分和多主题、公司简介关键词、财库公司的参考资产与披露链接。profile_hints 不用于打分 |
| slow_trend.steady / jump / swing | 稳步、单日涨幅主导、高波动三组。各前十及 eligible 总数。ex_best_pct 是剔除涨幅最大日的 20 自然日剩余复合收益 |
| signals | 最新完整收盘的独立扫描，使用慢趋势有效母池。return_5s 与 residual_z 都按五个交易日，volume_ratio 是近五日成交量中位数除以前二十日中位数 |
| signal_history | 最近 20 个交易日中实际有记录的日期和当前仍覆盖股票的上次信号、次数与后续价格变化。未观察到不能断言首次触发 |
| forward_evaluation | 5、20、60 个交易日的已完成前瞻研究。无成熟样本不得填零或声称胜率。仅限截止时间前已发布的同市场同版本结果 |

轮动的高点突破数需要连续 21 个收盘，成交占比比较两个窗口末日的真实成交金额在已分类可配对样本中的占比。组内至少 5 只、覆盖至少 60%，成交额还要求已分类共同样本整体有至少 60% 可配对。金额缺失不做推算。可选补充内容超过体积限制时由 omitted_for_size 记录删减项。主榜、日期和摘要校验维持原约束。

## 港美行业与 A/H 成交额

港美股先使用原有证券分类，再查 iShares 的 IWM、IWC、IWV、IXUS、IEFA 持仓。持仓日距当地收盘最多 10 个自然日，必须匹配挂牌市场、代码、资产类型和交易币种。有报价字段时跳过零价旧持仓。同一代码有多个有效且冲突的行业时，不用备用行业强行覆盖。

剩余股票按当地交易日和收盘价核对东财分类。仅映射含义明确的类别。跨行业类别再按挂牌代码和交易所查 Yahoo Finance 的股票资料。美股两位小数与更细报价仅在按美分四舍五入相同、两个行业源一致时可用于分类。这个精度例外不用于成交额。供应商行业和基金持仓都属于研究用行业分组，不能当成发行人披露的主营收入结构。

- 日报候选的 `industry`、周月股票的 `industries` 缺失时，从同一交易日的行业表补充，附 `industry_source`、`industry_asof`。明细使用 `sector_source`、`sector_asof`。行情商日期表示当次核对的行情交易日，基金日期表示持仓日。
- 行业轮动的 `paired_amount_eligible` 是本期、上期均有收益且行业已知的共同样本数。`paired_amount_count` 为其中两端都有成交额的证券数。`amount_observations_by_source` 按两个端点分别计数，总数等于配对数的两倍。`existing_panel` 表示原行情直接记录。不要把两个端点的成交占比变化解读为期间资金净流入。
- A 股用人民币，港股用港元。保留原有可信正数。补缺时先用 BaoStock 不复权日线和港交所主板港元日报，再查东财不复权日线。证券、交易日、币种、收盘价和截至时间都要匹配。不用成交量乘价格还原金额。周月单股成交变化只比较同一来源、两个半窗各至少两个观测日的均值，每半窗最多取末三天。
- 来源说明见 [港交所日报](https://www.hkex.com.hk/eng/stat/smstat/dayquot/qtn.asp)、[BaoStock 日线](https://www.baostock.com/mainContent?file=stockKData.md)、[iShares IWM](https://www.ishares.com/us/products/239710/ishares-russell-2000-etf) 和 [iShares IXUS](https://www.ishares.com/us/products/244048/ishares-core-msci-total-international-stock-etf)。

后台随 `scripts/update_slow_trend.py` 在收盘后采集。每轮每市场最多补两个缺少整批数据的交易日，并限量补单股缺口，滚动检查最近 40 个交易日。按交易日保存行业表，成交额库按市场、日期、代码、来源去重。原始数据仅在服务器 `data/market_evidence/` 与持仓缓存中保存。网页和导出仅读取本地数据。补充数据在实际采集后可见，旧快照、旧交易日的慢趋势评分和名单均保持原样。

## slow-6 的核验口径

- 慢趋势流动性取近 20 个交易日成交额中位数。比较前后两个窗口时，需有完整 40 日成交额。各窗口独立标注 `liquidity_basis` 和 `turnover_ratio_basis`。缺数据时，整个比较按每日收盘价乘成交股数计算代理值，标记为 `price_volume_proxy`，不写回实际成交额。美股自 units-cash-1-usd-v1 起同样执行完整窗口检查。科创板 688、689 的腾讯股数无需再乘 100。
- 美股相邻窗口最多补充近 60 个交易日内缺失的历史收盘。腾讯日线或 Yahoo 美元股票日线必须与采集时的最新主收盘和另外至少两日匹配，重叠日有冲突就拒用。价格按纽约交易日对齐，补入的行情字段与因子分开保存，先核对原收盘价，再统一复权。日线不得填补当前收盘、成交额或已有冲突记录。旧 180 日缓存只补早于 90 日基准的观测。
- `rotation.supplemented_by_source` 按本期和上期的基准日统计补充价格涉及的共同样本。分母为当期有完整起止价格的普通股候选。行业计算仍需至少 5 个共同样本，行业内共同样本至少覆盖当期的 60%。
- 首次成功冻结同时保存信号和对照。按同市场、同业、市值相差不超过 2 倍、当日成交额相差不超过 3 倍匹配，组内不重复使用对照。若未能匹配全部标的，只观察匹配子集。用 `matched_members`、`match_eligible_members`、`control_priced` 和 `control_gaps` 检查覆盖。新旧版本的结果分开评估。
- `non_overlapping_matched_control_excess_pp` 表示按信号时间预先排定的非重叠窗口中，策略配对子集相对对照的平均毛收益差，单位为百分点。样本数见同前缀的 `pairs`。成本情景从组合收益扣除 0、20、50 个基点。没有完成的窗口时保持空值。前瞻采价暂缺时仅在收盘后 5 小时内依照原定时器重试，间隔至少 15 分钟，含首次最多 3 次。
- 周月主文件接近 300,000 字节时可提前拆分。若 `market_extensions.detail_in` 或 `source_health[].full_sample_in` 存在，到本期 `equity_context.path` 按指针读取扩展和完整样例。明细上限为 600,000 字节，发布前核对摘要、市场、日期和父快照标识。

## 美股历史成交额

金额按纽约交易日和挂牌代码记录，单位为美元。只适用于美股个股，指数成交额继续单独核验。供应商报告的成交金额不能视为交易所逐笔合并后的审计值，也不能据此推算资金净流入。

1. 优先复用腾讯的常规收盘报价和已归档的 `agent_us_closes`。收盘之后取得、观测时间符合交易时段、成交股数和金额均为正、成交均价落在当日高低价区间内才采用。新报价还核对原始证券代码、美元标记及两处股数。
2. 新浪美股日线的 `a` 字段仅用于补历史缺口。排除采集时最新交易日，每条记录要有对应的独立收盘价和股数，股数差异不超过 0.1%，并核验成交均价。每只股票至少有 3 个与腾讯金额可比的交易日，其中至少 3 个且至少 90% 的金额偏差不超过 1%。这两处容差是本项目的验收阈值。跨源核验不通过时保留缺失。
3. 后台复用慢趋势定时任务，每轮最多请求 8 只，超时也记入当次交易日尝试。遭遇限制时停止，待后续交易日再检查。网页和快照只读本地缓存。补录不重写历史行情、已冻结榜单和既有归档。
4. 慢趋势的两个 20 交易日中位数可以使用通过核验的两家供应商的逐日成交额。每只展示股的 `observed_usd_sessions_by_source` 记录当次冻结时 40 日窗口的来源天数，具体计分看 `liquidity_basis` 和 `turnover_ratio_basis`。周月主榜单股的 `amount_change_pct` 单独限定同一来源，保留对比所用日期。旧行情中的未核实正数保留 `archive_unverified` 标识。收盘价、交易日及金额同时与独立保存的证据匹配时，保留归档原值，并用 `amount_verified_by` 和 `amount_verified_at` 说明核验来源和时间。
