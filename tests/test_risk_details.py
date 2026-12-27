from datetime import date, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch
import json

from modules.monitor import close_caps as cc, risk_details as rd


class Details(TestCase):
    def test_short_window_and_peers(self):
        days = [date(2026, 1, 1)+timedelta(days=i*2) for i in range(60)]
        p = list(range(10,70))
        pool = [(p,'a')]*4
        r = rd.compare(p[-25:], None, 'a', pool, days)
        self.assertIn('return_20d',r)
        for k in ('return_60d','volume_ratio','peer_excess_5s_pp','high_gap_pct'):
            self.assertNotIn(k,r)
        r = rd.compare(p,[1]*60,'a',pool+[(p,'a')],days)
        self.assertEqual(r['peer_excess_5s_pp'],0)
        self.assertEqual(r['volume_ratio'],1)
        self.assertIn('return_60d',r)

    def test_extension(self):
        with patch.object(rd.st,'history',return_value={i:[i] for i in range(1,5)}):
            self.assertEqual(rd._extension('CN','s',range(1,5),[2,4]),[2,4])
            self.assertEqual(rd._extension('CN','s',range(1,5),[3,4]),[1,2,3,4])

    def test_snapshot(self):
        now = datetime.now(rd.st.BJT)
        earlier = now-timedelta(seconds=2)
        end = now.date()
        with TemporaryDirectory() as d:
            root = Path(d)
            path = rd._path(root,'CN',end)
            path.parent.mkdir(parents=True)
            path.write_text(json.dumps(dict(board_time='t',checked_at=now.isoformat(),
                values={'s':dict(stage='y',return_20d=33,volume_ratio=2)})))
            rows = [dict(symbol='s',stage='x',return_20d=0)]
            rd.apply(root,'CN',end,'old',rows,now)
            rd.apply(root,'CN',end,'t',rows,earlier)
            self.assertNotIn('volume_ratio',rows[0])
            rd.apply(root,'CN',end,'t',rows,now)
            self.assertEqual(rows,[dict(symbol='s',stage='x',return_20d=0,volume_ratio=2)])
            cc._path(root,'CN',end).write_text(json.dumps(dict(market='CN',session=str(end),
                checked=now.isoformat(),rows={'s':[2,11,'name']})))
            caps = {}
            for price,cutoff in [(3,now),(2,earlier),(2,now)]:
                cc.overlay(root,'CN',end,{'s':{end:[price]}},caps,{},cutoff)
                self.assertEqual(caps,{'s':11} if price==2 and cutoff==now else {})
