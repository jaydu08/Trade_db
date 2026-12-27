import logging
import datetime
import concurrent.futures
import os
from pathlib import Path
from typing import List, Dict

import pandas as pd

from modules.analysis import daily_peers
from modules.analysis.tg_daily_board import read_board, save_board
from modules.market_sessions import archive_trading_day
from modules.ingestion.akshare_client import akshare_client
from core.llm import simple_prompt
from core.agent import Tools
from modules.monitor.notifier import Notifier
from modules.monitor.industry_intel import enrich_industry_labels
from modules.ingestion.market_cap import get_cn_market_metrics, get_hk_market_metrics
from modules.ingestion.us_market_cap import get_us_market_metrics
from modules.analysis.market_relative_strength import build_benchmark, save_benchmark


logger = logging.getLogger(__name__)

class MarketHeatMap:
    """
    市场热度榜单服务
    获取各市场涨幅靠前且活跃的个股，并使用 LLM 总结其上涨原因。
    """
    def __init__(self):
        self.executor = concurrent.futures.ThreadPoolExecutor(max_workers=5)
        self.enable_daily_attribution = str(
            os.getenv("ENABLE_HEATMAP_ATTRIBUTION", "0")
        ).strip().lower() in {"1", "true", "yes", "on"}
        self.enable_market_brief = str(
            os.getenv("ENABLE_HEATMAP_MARKET_BRIEF", "1")
        ).strip().lower() in {"1", "true", "yes", "on"}
        # A股热榜参数（可通过环境变量在线调参）
        # 指数基准可用时按相对强度入池；缺失时保留原分板块绝对涨幅门槛。
        self.cn_pct_min_main = float(os.getenv("CN_HEAT_MAIN_PCT_MIN", "5.0"))
        self.cn_pct_min_20cm = float(os.getenv("CN_HEAT_20CM_PCT_MIN", "6.0"))
        self.cn_pct_min_bj = float(os.getenv("CN_HEAT_BJ_PCT_MIN", "8.0"))
        self.cn_pct_fallback_min_main = float(os.getenv("CN_HEAT_MAIN_PCT_FALLBACK_MIN", "4.0"))
        self.cn_pct_fallback_min_20cm = float(os.getenv("CN_HEAT_20CM_PCT_FALLBACK_MIN", "5.0"))
        self.cn_pct_fallback_min_bj = float(os.getenv("CN_HEAT_BJ_PCT_FALLBACK_MIN", "6.0"))
        self.cn_hard_amount_min = float(os.getenv("CN_HARD_AMOUNT_MIN", "200000000"))
        self.cn_hard_total_mv_100m_min = float(os.getenv("CN_HARD_TOTAL_MV_100M_MIN", "50"))
        self.hk_hard_amount_min = float(os.getenv("HK_HARD_AMOUNT_MIN", "100000000"))
        self.us_hard_mcap_musd_min = float(os.getenv("US_HARD_MCAP_MUSD_MIN", "1000"))

    def _get_news_and_reason(self, symbol: str, name: str, pct_chg: float, market: str) -> str:
        """获取个股最新消息，并交给 LLM 极简归因"""
        try:
            # 双通道搜索：个股 + 市场背景（与异动归因链路保持一致口径）
            if market == 'US':
                q_specific = f"{symbol} stock news why down up today"
                q_market = "US stock market today main drivers tech news"
            elif market == 'HK':
                q_specific = f"{symbol} {name} 港股 股价 异动原因 暴涨 暴跌 财报"
                q_market = "港股 恒生科技 恒指 今日异动 大盘分析"
            else:
                q_specific = f"{symbol} {name} 股票 为什么 涨停 跌停 异动 最新公告"
                q_market = "A股 沪指 创业板 今日异动 板块 领涨"

            with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
                f_specific = pool.submit(Tools.web_search, q_specific)
                f_market = pool.submit(Tools.web_search, q_market)
                specific_news = f_specific.result(timeout=25)
                market_news = f_market.result(timeout=25)

            news_context = f"【个股专有资讯】:\n{specific_news}"
            if (
                len(specific_news) < 100
                or "暂无相关新闻" in specific_news
                or "所有搜索引擎均未返回有效结果" in specific_news
            ):
                news_context += f"\n\n【市场/大盘/板块背景】:\n{market_news}"

            # LLM 归因
            prompt = f"""
            标的：{name} ({symbol})
            状态：今日上涨 {pct_chg}%
            【新闻情报】
            {news_context}
            
            任务：
            请用 1-2 句话极其精简地概括该股票今天上涨的原因。例如："【低空经济活跃】多地出台飞行汽车政策支持。"
            如果找不到任何新闻，请回复："未找到明显新闻催化，或受资金及板块面影响。"
            """
            
            reason = simple_prompt(prompt, temperature=0.1)
            # 清理可能的 markdown 格式
            reason = reason.replace("```json", "").replace("```", "").strip()
            return reason
        except Exception as e:
            logger.warning(f"Failed to get reason for {symbol}: {e}")
            return "分析原因失败"

    def _get_market_brief(self, market: str) -> str:
        """获取市场级别简析（联网搜索 + LLM），失败时返回空字符串。"""
        query_map = {
            "CN": "A股 今天 收盘 盘后 复盘 主线 板块 资金 情绪",
            "HK": "港股 今天 收盘 复盘 恒指 恒生科技 资金流向",
            "US": "US stock market today close recap sectors movers macro",
        }
        query = query_map.get(market)
        if not query:
            return ""

        try:
            ctx = Tools.web_search(query)
        except Exception as e:
            logger.warning("Heatmap market brief search failed for %s: %s", market, e)
            return ""

        if not ctx or "未返回有效结果" in ctx:
            return ""

        prompt = f"""
你是交易员盘后快讯助手。请根据以下检索内容，输出 1-2 句市场简析，总字数不超过 70 字，聚焦当日主线、资金风格和风险点。

市场: {market}
检索内容:
{ctx[:2500]}
"""
        try:
            summary = simple_prompt(prompt, temperature=0.2)
            summary = str(summary or "").replace("`", "").strip()
            return summary[:120]
        except Exception as e:
            logger.warning("Heatmap market brief LLM failed for %s: %s", market, e)
            return ""

    def _persist_daily_rank_from_heatmap(self, market: str, results: List[Dict], rank_type: str = "change_pct"):
        """将热榜结果写入 DailyRank；change_pct 保持 TG 推送口径，daily_hot 供 Web 扩容。"""
        from sqlmodel import select
        from core.db import db_manager
        from domain.ledger.analytics import DailyRank

        today = datetime.datetime.now(daily_peers.BJT).date()
        rows = []
        for item in results:
            pct = float(item.get("pct_chg", 0) or 0)
            if pct <= 0:
                continue
            rows.append(
                DailyRank(
                    date=today,
                    market=market,
                    rank_type=rank_type,
                    symbol=str(item.get("symbol", "")),
                    name=str(item.get("name", "")),
                    price=float(item.get("price", 0) or 0),
                    change_pct=pct,
                    amount=float(item.get("amount", 0) or 0),
                    turnover_rate=float(item.get("turnover", 0) or 0),
                )
            )

        with db_manager.ledger_session() as session:
            existing = session.exec(
                select(DailyRank).where(
                    DailyRank.date == today,
                    DailyRank.market == market,
                    DailyRank.rank_type == rank_type,
                )
            ).all()
            for old in existing:
                session.delete(old)
            if rows:
                session.add_all(rows)
            session.commit()

        logger.info("DailyRank synced from heatmap: market=%s rank_type=%s rows=%s date=%s", market, rank_type, len(rows), today)

    def _generate_heatmap(self, df: pd.DataFrame, market: str, top_n: int = 10,
                          min_amount: float = 50_000_000, benchmark_pct=None, *,
                          labels=None, pick_n=None) -> List[Dict]:
        """Select from one completed-session frame before cutting the persisted research pool."""
        from modules.monitor.trend_service import TrendCalculator

        floor = max(min_amount, {"CN": self.cn_hard_amount_min, "HK": self.hk_hard_amount_min,
                                  "US": 20_000_000}[market])
        rows = daily_peers.candidates(df, market, labels or {}, benchmark_pct, floor, (
            (self.cn_pct_min_main, self.cn_pct_min_20cm, self.cn_pct_min_bj),
            (self.cn_pct_fallback_min_main, self.cn_pct_fallback_min_20cm, self.cn_pct_fallback_min_bj)))
        if not rows:
            return []

        # Tencent bulk quotes include cap in listing currency. Only look up gaps,
        # after peer ranking so a high-volume first pass cannot hide a leader.
        field, getter = {"CN": ("total_mv_100m", get_cn_market_metrics),
                         "HK": ("market_cap_100m_hkd", get_hk_market_metrics),
                         "US": ("market_cap_musd", get_us_market_metrics)}[market]
        if pick_n is not None:
            missing = [r for r in rows if not r[field]][:max(60, 3 * pick_n)]
            def recover(row):
                try:
                    metrics = getter(row["canonical_symbol"]) or {}
                    cap = daily_peers.finite(metrics.get(field), 0.)
                    if cap > 0:
                        row[field] = cap
                        if market == "US":
                            row["market_cap_100m_usd"] = cap / 100.
                except Exception as exc:
                    logger.warning("Cap lookup unavailable for %s (%s)", row["canonical_symbol"], type(exc).__name__)
            if missing:
                with concurrent.futures.ThreadPoolExecutor(max_workers=6) as ex:
                    list(ex.map(recover, missing))

        if market == "CN":
            rows = [r for r in rows if not r[field] or r[field] >= self.cn_hard_total_mv_100m_min]
        if market == "US":
            if pick_n is not None and not any(r[field] > 0 for r in rows):
                raise RuntimeError("US daily market-cap data unavailable for all candidates")
            rows = [r for r in rows if r[field] > 0 and r[field] >= self.us_hard_mcap_musd_min]
        limit = min(top_n, pick_n or top_n)
        picks = daily_peers.select(rows, market, limit, TrendCalculator)
        chosen = {r["canonical_symbol"] for r in picks}
        # Keep *all* picks in daily_hot even when quota balancing reached beyond its top N.
        return (picks + [r for r in rows if r["canonical_symbol"] not in chosen])[:top_n]

    @staticmethod
    def _describe_recurrence(market, day, rows):
        """Keep legacy catalyst intensity for readers. It never multiplies today's return."""
        from collections import defaultdict
        from sqlmodel import select
        from core.db import get_ledger_session
        from domain.ledger.analytics import TrendSeedPool
        from modules.monitor.trend_service import TrendCalculator

        symbols = [s for r in rows for s in TrendCalculator._symbol_candidates(r["symbol"], market)]
        records = defaultdict(list)
        with get_ledger_session() as db:
            history = db.exec(select(TrendSeedPool).where(
                TrendSeedPool.market == market, TrendSeedPool.symbol.in_(symbols),
                TrendSeedPool.date >= day - datetime.timedelta(days=7), TrendSeedPool.date <= day,
            ).order_by(TrendSeedPool.date.desc(), TrendSeedPool.symbol)).all()
            for entry in history:
                if entry.daily_reason:
                    records[daily_peers.identity(market, entry.symbol)].append((entry.date, entry.daily_reason))
        for row in rows:
            notes = records[row["canonical_symbol"]]
            _, row["signal_strength"] = TrendCalculator._aggregate_reasons_with_decay(notes, today=day)

    @staticmethod
    def _safe_float(value) -> float:
        try:
            return float(value or 0)
        except Exception:
            return 0.0

    @staticmethod
    def _format_trend_amount(value: float, market: str = "CN") -> str:
        amount = MarketHeatMap._safe_float(value)
        if amount <= 0:
            return "成交额:N/A"
        unit = "元" if market == "CN" else ""
        if amount >= 100_000_000:
            return f"成交额:{amount / 100_000_000:.1f}亿{unit}"
        if amount >= 10_000:
            return f"成交额:{amount / 10_000:.0f}万{unit}"
        return f"成交额:{amount:.0f}{unit}"

    @staticmethod
    def _format_trend_market_cap(value: float, market: str = "CN") -> str:
        cap = MarketHeatMap._safe_float(value)
        if cap <= 0:
            return "市值:N/A"
        unit = "亿元" if market == "CN" else "亿"
        if cap >= 10000:
            return f"市值:{cap / 10000:.2f}万{unit}"
        if cap >= 1000:
            return f"市值:{cap:.0f}{unit}"
        if cap >= 100:
            return f"市值:{cap:.1f}{unit}"
        return f"市值:{cap:.2f}{unit}"

    def _broadcast_trend_daily(self, market: str, target_date: datetime.date, items: List[Dict],
                               cn_total_amount: float = 0.0) -> bool:
        """One board and one notification. Replays never overwrite an earlier selection."""
        if read_board(market, target_date) is not None:
            logger.info("%s daily board already archived for %s", market, target_date)
            return False
        if not items:
            save_board(market, target_date, [])
            return False
        try:
            market_name = {'CN': 'A股', 'HK': '港股', 'US': '美股'}[market]
            msg_lines = [f"🔥 **{market_name} 分层精选日榜 (Top {len(items)})**"]
            msg_lines.append(f"📅 日期: {items[0].get('session_date') or target_date}")
            if market == 'CN' and cn_total_amount > 0:
                vol_str = f"{cn_total_amount/1e8:.0f} 亿" if cn_total_amount < 1e12 else f"{cn_total_amount/1e12:.2f} 万亿"
                msg_lines.append(f"📊 全市场成交额: **{vol_str}**")

            if self.enable_market_brief:
                try:
                    brief = self._get_market_brief(market)
                    if brief:
                        msg_lines.append(f"🧭 市场简析: {brief}")
                except Exception as e:
                    logger.warning("Build %s market brief failed for Trend TG: %s", market, e)

            msg_lines.append("")
            for idx, item in enumerate(items, 1):
                symbol = str(item.get("symbol", "") or "").strip()
                name = str(item.get("name", "") or "").strip()[:48] or symbol
                price = self._safe_float(item.get("close"))
                pct = self._safe_float(item.get("change_pct"))
                score = self._safe_float(item.get("trend_score"))
                industry = str(item.get("industry_label", "") or "").strip()
                catalyst = str(item.get("catalyst_tags", "") or "").strip()
                price_str = f"{price:.2f}" if price else "N/A"
                pct_str = f"{pct:+.2f}%"
                cap_str = self._format_trend_market_cap(item.get("market_cap"), market)
                amount_str = self._format_trend_amount(item.get("amount"), market)
                industry_text = f"  行业:[{industry}]" if industry else ""
                catalyst_text = f"  催化:[{catalyst}]" if catalyst else ""
                rs = item.get("relative_strength_pct")
                rs_basis = str(item.get("relative_strength_basis", "") or "").strip()
                rs_text = f"  相对{rs_basis}:{float(rs):+.2f}pp" if rs is not None and rs_basis else ""
                msg_lines.append(
                    f"**{idx}. {name} ({symbol})**  💰 现价: {price_str}  `{pct_str}`  "
                    f"{cap_str}  {amount_str}  评分:{score:.2f}{rs_text}{industry_text}{catalyst_text}"
                )
                msg_lines.append("")

            message = daily_peers.fit_message(msg_lines)
            try:
                from modules.monitor.trend_stages import digest
                changes = digest(Path(__file__).resolve().parents[2], market, target_date)
                if changes:
                    combined = message + "\n" + "\n".join(changes)
                    if len(combined.encode("utf-16-le")) <= 3800 * 2:
                        message = combined
            except Exception as exc:
                logger.warning("Trend changes omitted for %s (%s)", market, type(exc).__name__)
            if Notifier.broadcast(message) is not True:
                raise RuntimeError(f"{market} daily selection not accepted by Telegram")
            save_board(market, target_date, items)
            logger.info("Broadcasted %s Trend daily TG message", market)
            return True
        except Exception:
            logger.exception("Failed to broadcast/archive %s Trend daily message", market)
            raise

    def process_and_notify(self, market: str):
        """主入口：获取数据、计算热榜、获取归因、发送通知"""
        target_date = datetime.datetime.now(daily_peers.BJT).date()
        session = archive_trading_day(market, target_date)
        logger.info(f"Generating market heat map for {market}...")
        
        # 1. 获取行情
        df = pd.DataFrame()
        try:
            from modules.ingestion.akshare_client import AkShareClient
            if market == 'CN':
                # 东方财富接口(stock_zh_a_spot_em)在当前服务器被封，改用新浪批量接口
                # _fetch_bulk_sina 已被 HK/US 验证可用，CN同样支持
                df = AkShareClient._fetch_bulk_sina('CN')
            elif market == 'HK':
                df = akshare_client.get_stock_info_hk()
                if df.empty:
                    df = AkShareClient._to_rank_schema(AkShareClient._safe_call(["stock_hk_spot"]))
            elif market == 'US':
                df = akshare_client.get_stock_info_us()
                if df.empty:
                    df = AkShareClient._to_rank_schema(AkShareClient._safe_call(["stock_us_spot"]))
        except Exception as e:
            logger.error(f"Failed to fetch market data for {market}: {e}")
            raise RuntimeError(f'{market} heatmap quote acquisition failed') from e
        if df is None or df.empty:
            raise RuntimeError(f'{market} heatmap received no usable quotes')
        if session is None or read_board(market, target_date) is not None:
            logger.info("Skipping non-session or already archived %s heatmap for %s", market, target_date)
            return
        # Save breadth from the full pre-filter frame; never from the TG quota/Trend pool.
        try:
            from modules.ingestion.breadth_fallback import save_frame
            save_frame(Path(__file__).resolve().parents[2],market,df,
                       datetime.datetime.now(datetime.timezone.utc))
        except Exception as exc:
            logger.warning('Independent breadth archive failed for %s: %s',market,type(exc).__name__)
            
        # Use the full same-session cross-section before any positive-return filter.
        push_n = daily_peers.quota(market)
        persist_n = max(push_n, min(200, int(os.getenv("DAILY_HOT_PERSIST_TOP_N", "80") or 80)))
        min_amt = 20_000_000 if market == "US" else 50_000_000
        cn_total_amount = 0.0

        if market == 'CN':
            # 全市场成交额（过滤前对原始数据求和，保留真实总量）
            try:
                cn_total_amount = pd.to_numeric(
                    df['成交额'], errors='coerce'
                ).fillna(0).sum()
            except Exception:
                cn_total_amount = 0.0
        if market in {'CN', 'HK'}:
            try:
                from modules.monitor.market_activity import record_stock_turnover
                record_stock_turnover(market, df)
            except Exception as exc:
                logger.warning('Market activity turnover recording failed for %s: %s', market, exc)

        from modules.ingestion.tencent_quote import fetch_quotes
        df = daily_peers.prepare_frame(df, market, session, fetch_quotes)
        eligible = daily_peers.check_coverage(df, market, session)
        logger.info("%s daily same-session liquid coverage %s for %s", market, eligible, session)
        try:
            labels = daily_peers.labels_for(market, session)
        except Exception as exc:
            logger.warning("No cached %s peer labels (%s)", market, type(exc).__name__)
            labels = {}
        benchmark = build_benchmark(df, market, target_date)
        if benchmark:
            try:
                save_benchmark(benchmark)
                logger.info(
                    "%s relative-strength benchmark: %s %.2f%% (%s)",
                    market, benchmark["basis"], benchmark["return_pct"], benchmark["source"],
                )
            except OSError as exc:
                logger.warning("Could not save %s relative-strength benchmark: %s", market, exc)
        else:
            logger.warning("%s relative-strength benchmark unavailable; retaining legacy absolute gate", market)

        persist_stocks = self._generate_heatmap(
            df, market, top_n=persist_n, min_amount=min_amt,
            benchmark_pct=benchmark["return_pct"] if benchmark else None,
            labels=labels, pick_n=push_n,
        )
        top_stocks = persist_stocks[:push_n]
        if not top_stocks:
            logger.info("%s has no stocks meeting the daily gates; no fallback alert", market)
            self._broadcast_trend_daily(market, target_date, [])
            return

        persist_results = [dict(stock) for stock in persist_stocks]

        # 3. 日报智能归因（默认关闭）
        results = []
        if self.enable_daily_attribution:
            futures = {}
            for stock in top_stocks:
                f = self.executor.submit(
                    self._get_news_and_reason,
                    stock['symbol'],
                    stock['name'],
                    stock['pct_chg'],
                    market
                )
                futures[f] = stock

            for f in concurrent.futures.as_completed(futures):
                stock = futures[f]
                reason = f.result()
                stock['reason'] = reason
                results.append(stock)
        else:
            for stock in top_stocks:
                enriched = dict(stock)
                enriched["reason"] = ""
                results.append(enriched)
            
        # Attribution futures finish out of order. Keep the exact quota selection.
        results.sort(key=daily_peers.order)

        # 细分行业标签（保留作为催化剂全空时的最终兜底）
        try:
            enrich_industry_labels(results, market)
        except Exception as e:
            logger.warning(f"Failed to enrich industry labels ({market}): {e}")

        # 催化剂(马甲)标签
        try:
            from modules.monitor.catalyst_service import resolve_catalysts
            resolve_catalysts(results, market)
        except Exception as e:
            logger.warning(f"Failed to resolve catalysts ({market}): {e}")
            for s in results:
                s.setdefault("catalyst_tags", "催化剂解析异常")
                s.setdefault("catalyst_source", f"error:{e}")

        # 技术形态标签
        try:
            from modules.monitor.pattern_tagger import tag_patterns
            tag_patterns(results, market)
        except Exception as e:
            logger.warning(f"Failed to tag patterns ({market}): {e}")
            for s in results:
                s.setdefault("pattern_tag", "")

        # 4. 宽候选池落库给 Web 当日强势；TG 推送仍只使用 results。
        persist_map = {str(r.get("symbol", "")): dict(r) for r in persist_results if str(r.get("symbol", ""))}
        for r in results:
            sym = str(r.get("symbol", ""))
            if sym:
                persist_map[sym] = dict(r)
        persist_rows = sorted(persist_map.values(), key=lambda x: float(x.get("pct_chg", 0) or 0), reverse=True)

        try:
            self._persist_daily_rank_from_heatmap(market, results, rank_type="change_pct")
            self._persist_daily_rank_from_heatmap(market, persist_rows, rank_type="daily_hot")
        except Exception as e:
            logger.error(f"Failed to persist DailyRank from heatmap ({market}): {e}")
        
        # 5. 存入长线趋势种子池和日线快照；heatmap 保持 TG 原口径，daily_hot 供 Web 扩容。
        try:
            from modules.monitor.trend_service import TrendService
            pool_items = []
            for r in results:
                reason = str(r.get("reason", "") or "").strip()
                catalyst = str(r.get("catalyst_tags", "") or "").strip()
                pattern = str(r.get("pattern_tag", "") or "").strip()
                if not reason:
                    if catalyst and pattern:
                        reason = f"{catalyst} | {pattern}"
                    else:
                        reason = catalyst or pattern or ""
                pool_items.append({"symbol": r["symbol"], "name": r["name"], "reason": reason})
            TrendService.add_to_pool(market, pool_items)

            def _to_bar_items(rows):
                return [
                    {
                        "symbol": r.get("symbol", ""),
                        "name": r.get("name", ""),
                        "price": float(r.get("price", 0) or 0),
                        "pct_chg": float(r.get("pct_chg", 0) or 0),
                        "amount": float(r.get("amount", 0) or 0),
                        "turnover_rate": float(r.get("turnover", 0) or 0),
                        "catalyst_tags": str(r.get("catalyst_tags", "") or ""),
                    }
                    for r in rows
                ]

            TrendService.save_daily_bars(market, _to_bar_items(results), source="heatmap")
            TrendService.save_daily_bars(market, _to_bar_items(persist_rows), source="daily_hot")
        except Exception as e:
            logger.error(f"Failed to add heatmap results to TrendSeedPool: {e}")

        previous = {}
        try:
            self._describe_recurrence(market, target_date, results)
        except Exception as exc:
            logger.warning("Optional historical intensity unavailable for %s (%s)", market, type(exc).__name__)
        for offset in range(1, 8):
            old = read_board(market, target_date - datetime.timedelta(days=offset))
            for sym in {r["symbol"] for r in (old or {}).get("items", []) if isinstance(r, dict) and r.get("symbol")}:
                previous[sym] = previous.get(sym, 0) + 1
        items = daily_peers.display_items(results, market, session, benchmark, previous)
        self._broadcast_trend_daily(market, target_date, items, cn_total_amount)


heatmap_service = MarketHeatMap()

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    heatmap_service.process_and_notify("CN")
