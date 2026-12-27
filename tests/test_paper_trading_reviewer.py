import datetime
import unittest
from unittest.mock import patch

import pandas as pd

from modules.paper_trading.reviewer import PaperTradeReviewer
from modules.monitor.news_intel import _is_related_symbol


class PaperTradeReviewerTests(unittest.TestCase):
    def test_calc_pct_from_df_cn_columns(self):
        df = pd.DataFrame([{"收盘": 10}, {"收盘": 12}])
        self.assertEqual(PaperTradeReviewer._calc_pct_from_df(df), 20.0)

    def test_calc_pct_from_df_close_columns(self):
        df = pd.DataFrame([{"close": 20}, {"close": 18}])
        self.assertEqual(PaperTradeReviewer._calc_pct_from_df(df), -10.0)

    def test_calc_pct_from_df_invalid(self):
        df = pd.DataFrame([{"foo": 1}, {"foo": 2}])
        self.assertIsNone(PaperTradeReviewer._calc_pct_from_df(df))

    def test_is_related_symbol_list(self):
        self.assertTrue(_is_related_symbol(["00700", "AAPL"], "00700"))

    def test_is_related_symbol_csv(self):
        self.assertTrue(_is_related_symbol("00700, 000001", "000001"))

    def test_is_related_symbol_miss(self):
        self.assertFalse(_is_related_symbol("00700,000001", "600519"))

    @patch("modules.paper_trading.reviewer.get_symbol_news_events")
    def test_fetch_related_events(self, events):
        day = datetime.date.today()
        events.return_value = [dict(date=day, source="targeted_news", headline="腾讯发布新产品")]
        start = day - datetime.timedelta(days=1)
        text = PaperTradeReviewer._fetch_related_events("00700", start)
        events.assert_called_once_with(symbol="00700", start_date=start, max_items=24)
        self.assertIn("腾讯发布新产品", text)
        self.assertIn("定向", text)

    def test_disabled_news_source(self):
        self.assertIn("暂无", PaperTradeReviewer._fetch_related_events("00700", datetime.date.today()))


if __name__ == "__main__":
    unittest.main()
