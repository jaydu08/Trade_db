from datetime import date, timedelta
import unittest

if __package__:
    from . import replay
else:
    import replay


class ReplayTests(unittest.TestCase):
    def test_market_holidays_and_us_clock(self):
        self.assertNotIn(date(2026,12,25),replay.sessions("HK"))
        self.assertIn(date(2026,12,24),replay.sessions("HK"))
        self.assertEqual(replay.cutoff("US",date(2026,12,24)).date(),date(2026,12,28))
        self.assertEqual(replay.market_close("US",date(2026,12,24)).hour,2)
        self.assertEqual(replay.session("US",date(2026,12,25),"agent_us_verified_close"),date(2026,12,24))
        self.assertEqual(replay.session("US",date(2026,12,24),"scan_eod"),date(2026,12,24))

    def test_point_in_time_and_duplicate_conflicts(self):
        t=replay.cutoff("HK",date(2026,12,24))
        rows=[("A",12,t,"daily_hot"),("A",11,t,"heatmap"),("A",15,t+timedelta(seconds=1),"scan_eod"),
              ("B",10,t,"trend_pool_history_backfill"),("C",3,t,"scan_eod"),("C",4,t,"scan_eod")]
        self.assertEqual(replay.at(rows,t),{"A":11})
        self.assertEqual(replay.at(rows[::-1],t),{"A":11})
        self.assertEqual(replay.at(rows,t+timedelta(seconds=1)),{"A":15})

    def test_single_jump_and_ties(self):
        x=replay.measure([1]*20+[1.3])
        y=replay.measure([1.3**(i/20) for i in range(21)])
        self.assertEqual(x[-1],1)
        self.assertAlmostEqual(y[-1],0.05)
        self.assertIsNone(replay.measure([1]*20+[2]))
        self.assertEqual(replay.scores({'A':x,'B':x}),{'A':(.5,)*4,'B':(.5,)*4})

    def test_boundary_purge_and_missing_forward(self):
        dates=replay.sessions("CN")
        bars={d:[(str(i),100*(1+i/1e3)**t,replay.cutoff("CN",d),"scan_eod")
                 for i in range(10)] for t,d in enumerate(dates)}
        result=replay.period("CN",bars)
        for r in result["observations"]:
            if r["phase"]=="dev":
                self.assertLess(r["exit"],str(replay.SPLIT))
            else:
                self.assertGreaterEqual(r["signal"],str(replay.SPLIT))
        self.assertEqual(result["coverage"]["excluded_boundary"],6)
        # Remove the future label of a top name. No replacement candidate is allowed.
        first=result["observations"][0]
        bars[date.fromisoformat(first["exit"])].pop(-1)
        filtered=replay.period("CN",bars)
        self.assertNotIn(first["signal"],{r["signal"] for r in filtered["observations"]})


if __name__=="__main__":
    unittest.main()
