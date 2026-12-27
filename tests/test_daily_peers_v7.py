"""No public calls. Synthetic data exercises exclusions and ranking mechanics only."""
from collections import Counter
from contextlib import ExitStack
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

import pandas as pd

from modules.analysis import daily_peers as daily, market_relative_strength as strength, tg_daily_board
from modules.analysis.heatmap import MarketHeatMap
from modules.monitor.trend_service import TrendCalculator
from modules.monitor.notifier import Notifier


CLOSE = date(2026, 12, 24)
ARCHIVE = date(2026, 12, 25)
CHECKED = datetime.fromisoformat("2026-12-25T07:00:00+08:00")


def quote(symbol, pct, *, stamp="2026-12-24 13:00:00", cap=100e9, amount=1e9):
    return {"名称": symbol, "代码": symbol, "行情来源": "Tencent", "行情时间": stamp,
            "涨跌幅": pct, "成交额": amount, "行情市值": cap, "最新价": 10.}


def grouped(records, market="US", benchmark=1.):
    labels = {daily.identity(market, r["代码"]): [sector, "fixture", str(CLOSE)]
              for r, sector in records if sector}
    return daily.candidates(pd.DataFrame(r for r, _ in records), market, labels, benchmark,
                            20_000_000, ((5, 6, 8), (4, 5, 6)))


class DailyPeers(unittest.TestCase):
    def setUp(self):
        env = patch.dict(os.environ, {"TREND_BUCKET_ENABLE": "1", "TREND_QUOTA_US": "3,5,2",
                                      "TREND_US_LARGE_MUSD": "50000", "TREND_US_MID_MUSD": "5000"})
        env.start()
        self.addCleanup(env.stop)

    def test_asof_early_closes_alias_conflict_stale_and_future(self):
        rows = [quote("BRK.B", 4), quote("106.BRK.B", 4), quote("BRK.A", 4),
                quote("BAD", 9), quote("105.BAD", 5), quote("PRE", 4, stamp="2026-12-24 12:59:59"),
                quote("OLD", 4, stamp="2026-12-23 16:00:00"), quote("FUT", 4, stamp="2026-12-24 19:00:00"),
                quote("BADPRICE", 2, amount=float("nan")), quote("BADSTAMP", 3, stamp=None)]
        for data in (rows, rows[::-1]):
            obs = daily.closed_frame(pd.DataFrame(data), "US", CLOSE, CHECKED)
            self.assertEqual(set(obs["代码"]), {"106.BRK.B", "BRK.A"})
        hk = [quote("00700", 4, stamp="2026-12-24 12:08:00"),
              quote("09988", 4, stamp="2026-12-24 11:59:59")]
        self.assertEqual(daily.closed_frame(pd.DataFrame(hk), "HK", CLOSE, CHECKED)["代码"].tolist(), ["00700"])

    def test_us_benchmark_uses_ny_session_and_beijing_archive(self):
        with patch.object(strength, "fetch_index_return", return_value={"return_pct": 1.}) as fetch:
            result = strength.build_benchmark(pd.DataFrame(), "US", ARCHIVE)
            fetch.assert_called_once_with("US", CLOSE)
            self.assertEqual((result["date"], result["session_date"]), (str(ARCHIVE), str(CLOSE)))
            self.assertIsNone(strength.build_benchmark(pd.DataFrame(), "US", date(2026,12,26)))
            self.assertIsNone(strength.asof_close("US", CLOSE, "2026-12-24 12:59:59"))

    def test_undated_and_sina_us_proxy_recovered_in_one_bulk_call(self):
        frame = pd.DataFrame([dict(quote("A", 5.), 行情来源="Sina"),
                              dict(quote("B", 6.), 行情来源=None, 行情时间=None),
                              quote("C", 6.), quote("D", 4., stamp="2026-12-23 16:00:00")])
        q = dict(provider="Tencent", timestamp="2026-12-24 13:01:00", price=20.,
                 pct_chg=3., amount=50e6, market_cap=10e9)
        fetch = Mock(return_value={"A":q, "B":dict(q, timestamp="2026-12-24 09:35:00")})
        result = daily.prepare_frame(frame, "US", CLOSE, fetch, lambda: CHECKED)
        fetch.assert_called_once_with(["A","B"], "US")
        self.assertEqual(set(result["代码"]), {"A","C"})
        self.assertEqual(result.loc[result["代码"]=="A","成交额"].iloc[0], 50e6)
        fetch.reset_mock()
        again = daily.prepare_frame(result, "US", CLOSE, fetch, lambda: CHECKED)
        fetch.assert_not_called()
        self.assertEqual(len(again), 2)

    def test_hk_boundary_only_same_price_dated_official_daily_close(self):
        from modules.ingestion import hk_turnover, session_amounts
        for day, hour in ((CLOSE, 11), (date(2026,12,23), 15)):
            stamp = f"{day} {hour}:59:59"
            data = pd.DataFrame([quote("00700", 4., stamp=stamp),
                                 quote("00941", 4., stamp=stamp),
                                 quote("09988", 4., stamp=f"{day} {hour}:59:00"),
                                 quote("01810", 4., stamp="2026-12-22 15:59:59"),
                                 quote("00001", 4., stamp=stamp)])
            seen = f"{day}T18:00:00+08:00"
            records={("00700",str(day)):(10, 888e6, hk_turnover.SOURCE, seen),
                     ("00941",str(day)):(11, 999e6, hk_turnover.SOURCE, seen),
                     ("09988",str(day)):(10, 800e6, hk_turnover.SOURCE, seen),
                     ("01810",str(day)):(10, 900e6, hk_turnover.SOURCE, seen),
                     ("00001",str(day)):(10, 700e6, session_amounts.EM_SOURCE, seen)}
            with patch.object(session_amounts, "lookup", return_value=records), \
                 patch.object(session_amounts, "complete_days", return_value={day}), \
                 patch.object(hk_turnover, "fetch") as hkex:
                result = daily.prepare_frame(data, "HK", day, Mock(), lambda: CHECKED)
                hkex.assert_not_called()
            self.assertEqual(result["代码"].tolist(), ["00700"])
            self.assertEqual(result["行情时间"].tolist(), [stamp])
            rows = daily.candidates(result, "HK", {}, 0., 1e8, ())
            item = daily.display_items(rows, "HK", day, None)[0]
            self.assertEqual((item["amount"], item["amount_source"]), (888e6, hk_turnover.SOURCE))
            self.assertEqual((item["quote_observed_at"], item["close_verified_at"]), (stamp, seen))

    def test_hk_reread_official_quotation_once_no_late_or_incomplete_data(self):
        from modules.ingestion import hk_turnover
        frame = pd.DataFrame([quote(s, 4., stamp="2026-12-24 11:59:59") for s in ["00700","00941"]])
        with tempfile.TemporaryDirectory() as tmp, patch.object(hk_turnover, "fetch") as query:
            query.return_value = {"00700": (10., 1e9), "00941": (10.4, 2e9)}
            early = lambda: datetime.fromisoformat("2026-12-24T12:09:59+08:00")
            self.assertTrue(daily.prepare_frame(frame, "HK", CLOSE, Mock(), early, root=Path(tmp)).empty)
            query.assert_not_called()
            result = daily.prepare_frame(frame, "HK", CLOSE, Mock(), lambda: CHECKED, root=Path(tmp))
            self.assertEqual(result["代码"].tolist(), ["00700"])
            query.assert_called_once_with(CLOSE)
            query.return_value = {}
            missing = daily.prepare_frame(frame, "HK", CLOSE, Mock(), lambda: CHECKED, root=Path(tmp))
            self.assertTrue(missing.empty)
            with self.assertRaises(RuntimeError):
                daily.check_coverage(missing, "HK", CLOSE)

    def test_no_freezing_an_empty_board_for_cap_provider_outage(self):
        frame = pd.DataFrame([quote("TEST", 6., cap=0)])
        with patch("modules.analysis.heatmap.get_us_market_metrics", return_value={}), \
                self.assertRaisesRegex(RuntimeError, "market-cap data unavailable"):
            MarketHeatMap()._generate_heatmap(frame, "US", benchmark_pct=0., pick_n=10)

    def test_minimum_dated_coverage_uses_both_return_directions(self):
        for market, minimum in strength.FALLBACK_MIN_ROWS.items():
            rows = [quote(f"{i + 1:05d}", -3.) for i in range(minimum)]
            rows[-1]["涨跌幅"] = 5.
            self.assertEqual(daily.check_coverage(pd.DataFrame(rows), market, CLOSE), minimum)
            rows[0]["成交额"] = 1
            with self.assertRaisesRegex(RuntimeError, "insufficient same-session"):
                daily.check_coverage(pd.DataFrame(rows), market, CLOSE)

    def test_telegram_ack_is_explicit_and_handles_plain_fallback(self):
        with patch.dict(os.environ, {"TELEGRAM_BOT_TOKEN": "fixture", "TELEGRAM_ADMIN_ID": "123"}), \
                patch("modules.monitor.notifier.requests.post") as post, \
                patch("modules.monitor.notifier.time.sleep"):
            post.return_value.status_code = 200
            post.return_value.json.return_value = {"ok": False}
            self.assertIs(Notifier.broadcast("test"), False)
            self.assertEqual(post.call_count, 3)
            post.return_value.json.return_value = {"ok": True}
            self.assertIs(Notifier.broadcast("test"), True)
            post.side_effect = [Mock(status_code=400, text="parse error"), post.return_value]
            self.assertIs(Notifier.broadcast("test"), True)
            self.assertNotIn("parse_mode", post.call_args.kwargs["json"])
            self.assertIs(Notifier.send_telegram(0, "test"), False)

    def test_rejection_never_freezes_selection(self):
        worker = MarketHeatMap()
        worker.enable_market_brief = False
        items = daily.display_items(grouped([(quote("TEST", 6.), None)]), "US", CLOSE, None)
        with tempfile.TemporaryDirectory() as td, patch.object(tg_daily_board, "BOARD_DIR", td), \
                patch("modules.analysis.heatmap.Notifier.broadcast", return_value=False), \
                patch("modules.monitor.trend_stages.digest", return_value=[]):
            with self.assertRaisesRegex(RuntimeError, "not accepted"):
                worker._broadcast_trend_daily("US", ARCHIVE, items)
            self.assertIsNone(tg_daily_board.read_board("US", ARCHIVE))

    def test_long_optional_descriptions_trimmed_without_losing_picks(self):
        lines = [f"**{i}. Symbol{i}**  值  催化:[" + "📍" * 500 + "]" for i in range(12)]
        message = daily.fit_message(lines)
        self.assertEqual(message.count("Symbol"), 12)
        self.assertLessEqual(len(message.encode("utf-16-le")) // 2, 3800)

    def test_leave_out_and_peer_pool_includes_market_laggards(self):
        data = [(quote("105.MSTR", 6.), "tech")]
        data += [(quote("PEER" + s, n), "tech") for n,s in zip([-8., -4., -3., 0., 3.], "ABCDE")]
        data += [(quote("TQQQ", 18.), "tech"), (quote("TINY", 40., amount=1.), "tech")]
        rows = grouped(data)
        self.assertEqual(len(rows), 1)
        r = rows[0]
        self.assertEqual((r["peer_count"], r["peer_median_pct"], r["peer_excess_pp"]), (5, -3., 9.))
        self.assertEqual((r["trend_score"], r["relative_strength_pct"]), (7., 5.))
        self.assertIsNone(r["peer_missing_reason"])

    def test_missing_sector_and_sparse_peers_distinguished(self):
        rows = grouped([(quote("NO", 8), None), (quote("TEST", 5), "sector"),
                        (quote("ONE", -4), "sector")])
        self.assertEqual([r["peer_missing_reason"] for r in rows],
                         ["sector_unavailable", "insufficient_other_peers"])
        self.assertEqual([r["peer_count"] for r in rows], [0, 1])
        self.assertEqual([r["trend_score"] for r in rows], [7, 4])
        self.assertTrue(all(r["peer_excess_pp"] is None for r in rows))

    def test_no_market_cap_multiplier_and_tie_breaks(self):
        data = [(quote("BIG", 4, cap=500e9), None), (quote("MID", 6, cap=60e9), None),
                (quote("AAA", 6, cap=58e9), None)]
        for records in (data, data[::-1]):
            rows = grouped(records)
            self.assertEqual([r["symbol"] for r in rows], ["AAA", "MID", "BIG"])
            self.assertEqual([r["trend_score"] for r in rows], [5,5,3])

    def test_peer_ranking_precedes_positive_top_cut(self):
        frame = [quote(f"{i:05d}", 8.) for i in range(1, 75)] + [quote("02313", 6.)]
        frame += [quote(f"{i:05d}", -5.) for i in range(80, 86)]
        labels = {r["代码"]: ["A" if int(r["代码"]) < 80 else "B", "fixture", None] for r in frame}
        rows = MarketHeatMap()._generate_heatmap(pd.DataFrame(frame), "HK", top_n=7, benchmark_pct=1., labels=labels)
        self.assertEqual(len(rows), 7)
        self.assertEqual(rows[0]["symbol"], "02313")
        self.assertEqual(rows[0]["peer_count"], 6)

    def test_market_quotas_keep_buckets(self):
        frame = [quote(f"C{i}", 6. + i * .1, cap=cap) for i, cap in enumerate([70e9]*6 + [8e9]*7 + [3e9]*8)]
        rows = MarketHeatMap()._generate_heatmap(pd.DataFrame(frame), "US", top_n=15, benchmark_pct=1., pick_n=10)
        self.assertEqual(Counter(r["cap_bucket"] for r in rows[:10]), {"large":3, "mid":5, "small":2})
        self.assertEqual(len({r["canonical_symbol"] for r in rows}), 15)

    def test_diversity_is_only_for_near_ties_in_same_bucket(self):
        data = [(quote("A", 9.), "A"), (quote("B", 8.), "A"), (quote("C", 7.), "A"),
                (quote("D", 6.8), "B"), (quote("E", 4.), "C")]
        with patch.dict(os.environ, {"TREND_QUOTA_US": "3,0,0"}):
            selected = daily.select(grouped(data), "US", 3, TrendCalculator)
            self.assertEqual([r["symbol"] for r in selected], ["A", "B", "D"])
            data[3][0]["行情市值"] = 8e9
            selected = daily.select(grouped(data), "US", 3, TrendCalculator)
            self.assertEqual([r["symbol"] for r in selected], ["A", "B", "C"])

    def test_cn_board_positive_gates_preserved(self):
        rows = grouped([(quote("600000", 3.), None), (quote("300001", 3.), None),
                        (quote("920001", 4.), None), (quote("688001", 6.), None)], "CN", benchmark=0.)
        self.assertEqual([r["symbol"] for r in rows], ["688001", "600000"])
        self.assertEqual([r["trend_score"] for r in rows], [3., 3.])
        rows = grouped([(quote("600000", 4.), None)], "CN", benchmark=None)
        self.assertEqual(rows[0]["trend_score"], 4.)
        self.assertIsNone(rows[0]["relative_strength_pct"])

    def test_hk_tiny_and_inverse_not_counted(self):
        frame = [quote("02313", 2.8), quote("00700", 4., amount=10e6), quote("07552", 5.)]
        names = {r["代码"]: ["A", "fixture", None] for r in frame}
        rows = MarketHeatMap()._generate_heatmap(pd.DataFrame(frame), "HK", benchmark_pct=-1.03, labels=names)
        self.assertEqual(len(rows), 1)
        self.assertEqual((rows[0]["symbol"], rows[0]["peer_count"]), ("02313", 1))

    def test_read_only_catalogue_conflicting_old_and_invalid_labels(self):
        with tempfile.TemporaryDirectory() as td, patch("modules.ingestion.sector_sources._obtain") as request:
            root = Path(td)
            folder = root / "data" / "slow_trend"
            folder.mkdir(parents=True)
            (folder/"ITOT.sectors.json").write_text(json.dumps(
                {"asof": str(CLOSE), "labels": {"A":"工业","B":"信息技术","C":"医疗健康"}}))
            (folder/"IWM.listed-v1.json").write_text(json.dumps(
                {"fund":"IWM", "asof": str(CLOSE), "labels": {"US":{"A":"金融","B":"信息技术","D":"医疗健康"}}}))
            (folder/"IWC.listed-v1.json").write_text(json.dumps(
                {"fund":"IWC", "asof": "2026-11-01", "labels": {"US":{"E":"工业"}}}))
            self.assertEqual(set(daily.labels_for("US", CLOSE, root)), {"B","C","D"})
            request.assert_not_called()

    def test_archive_one_message_and_no_historical_replay(self):
        rows = grouped([(quote("105.MSTR", 6.), "tech")])
        items = daily.display_items(rows, "US", CLOSE, {"basis": "标普500"})
        self.assertEqual(items[0]["symbol"], "MSTR")
        self.assertEqual(items[0]["session_date"], "2026-12-24")
        worker = MarketHeatMap()
        worker.enable_market_brief = False
        with tempfile.TemporaryDirectory() as tmp, patch.object(tg_daily_board, "BOARD_DIR", tmp), \
                patch("modules.analysis.heatmap.Notifier.broadcast", return_value=True) as send, \
                patch("modules.monitor.trend_stages.digest", return_value=["","趋势变化","A","B","C"]) as digest:
            worker._broadcast_trend_daily("US", ARCHIVE, items)
            worker._broadcast_trend_daily("US", ARCHIVE, items)
            send.assert_called_once()
            digest.assert_called_once()
            self.assertTrue(send.call_args.args[0].endswith("趋势变化\nA\nB\nC"))
            self.assertEqual(tg_daily_board.read_board("US", ARCHIVE)["items"], items)
            worker._broadcast_trend_daily("HK", CLOSE, [])
            send.assert_called_once()

    def test_eod_to_archived_tg_board_and_two_ledger_pools(self):
        from modules.analysis import heatmap
        from modules.monitor.trend_service import TrendService

        frame = pd.DataFrame(quote(f"E{i}", 8. - i / 10 if i < 20 else -1.) for i in range(260))
        labels = {symbol: ["能源", "fixture", None] for symbol in frame["代码"]}
        worker = MarketHeatMap()
        worker.enable_market_brief = worker.enable_daily_attribution = False
        clock = SimpleNamespace(datetime=Mock(now=lambda zone: CHECKED.astimezone(zone)),
                                timedelta=timedelta, timezone=timezone)
        with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
            bind = stack.enter_context
            bind(patch.dict(os.environ, {"HEATMAP_TREND_US_TOP_N": "10", "DAILY_HOT_PERSIST_TOP_N": "80"}))
            bind(patch.object(heatmap, "datetime", clock))
            bind(patch.object(heatmap.akshare_client, "get_stock_info_us", return_value=frame))
            bind(patch.object(tg_daily_board, "BOARD_DIR", tmp))
            bind(patch.object(heatmap, "save_benchmark"))
            bind(patch.object(heatmap, "enrich_industry_labels"))
            bind(patch.object(worker, "_describe_recurrence"))
            bind(patch.object(daily, "labels_for", return_value=labels))
            bind(patch.object(strength, "fetch_index_return", return_value={"basis":"标普500", "return_pct":1., "source":"fixture"}))
            bind(patch("modules.ingestion.breadth_fallback.save_frame"))
            quotes = bind(patch("modules.ingestion.tencent_quote.fetch_quotes"))
            bind(patch("modules.monitor.pattern_tagger.tag_patterns"))
            bind(patch("modules.monitor.catalyst_service.resolve_catalysts"))
            bind(patch("modules.monitor.trend_stages.digest", return_value=[]))
            ranks = bind(patch.object(worker, "_persist_daily_rank_from_heatmap"))
            seeds = bind(patch.object(TrendService, "add_to_pool"))
            bars = bind(patch.object(TrendService, "save_daily_bars"))
            send = bind(patch.object(Notifier, "broadcast", return_value=True))
            worker.process_and_notify("US")
            worker.process_and_notify("US")
            quotes.assert_not_called()
            send.assert_called_once()
            self.assertIn(str(CLOSE), send.call_args.args[0])
            self.assertEqual([len(c.args[1]) for c in ranks.call_args_list], [10,20])
            self.assertEqual([len(c.args[1]) for c in bars.call_args_list], [10,20])
            board = tg_daily_board.read_board("US", ARCHIVE)["items"]
            self.assertEqual([r["symbol"] for r in board], [r["symbol"] for r in seeds.call_args.args[1]])
            self.assertEqual(board[0]["peer_count"], 259)
            self.assertEqual(board[0]["peer_excess_pp"], 9.)

    def test_optional_changes_failure_or_oversize_never_replaces_daily_message(self):
        items = daily.display_items(grouped([(quote("105.MSTR", 6.), "tech")]), "US", CLOSE, None)
        worker = MarketHeatMap()
        worker.enable_market_brief = False
        for change in (RuntimeError(), ["📍", "A" * 3800]):
            with tempfile.TemporaryDirectory() as tmp, patch.object(tg_daily_board, "BOARD_DIR", tmp), \
                    patch("modules.analysis.heatmap.Notifier.broadcast", return_value=True) as send, \
                    patch("modules.monitor.trend_stages.digest", side_effect=[change]):
                worker._broadcast_trend_daily("US", ARCHIVE, items)
                send.assert_called_once()
                self.assertIn("MSTR", send.call_args.args[0])
                self.assertNotIn("📍", send.call_args.args[0])


if __name__ == "__main__":
    unittest.main()
