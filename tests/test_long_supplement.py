from datetime import date, datetime, timedelta, timezone
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from modules.monitor import long_supplement as sup


NOW=datetime(2026,12,26,4,tzinfo=timezone.utc)
END=date(2026,12,25)
DAYS=sup.lc._days('CN',END)


def fixture():
    row=dict(symbol='600000',prices=[100]*60)
    entry=dict(symbol=row['symbol'],checked_at=NOW.isoformat(),bars={str(d):[100,1000] for d in DAYS})
    rec=dict(symbol=row['symbol'],market='CN',source=sup.adj.SOURCES['CN'],
             session_date=str(END),checked_at=NOW.isoformat(),
             factors=[[str(DAYS[0]),1.1,0],[str(DAYS[-70]),1,0]])
    return row,entry,rec


class AlternativeLongHistory(unittest.TestCase):
    def test_calendar_and_overlap(self):
        row,entry,rec=fixture()
        info=sup._describe('CN',END,row,entry,rec,NOW)
        self.assertEqual(info['quality'],'ok')
        self.assertEqual(info['return_120s_pct'],10)
        self.assertEqual(info['return_250s_pct'],10)
        self.assertEqual(info['start_250s'],str(DAYS[0]))
        self.assertIn('BaoStock',info['source'])
        self.assertIn('Sina',info['source'])
        row['prices'][1]=102
        with self.assertRaisesRegex(ValueError,'overlap_conflict'):
            sup._describe('CN',END,row,entry,rec,NOW)

    def test_incomplete_paths_and_future_observations(self):
        row,entry,rec=fixture()
        with self.assertRaisesRegex(ValueError,'observation_cutoff'):
            sup._describe('CN',END,row,entry,rec,NOW-timedelta(minutes=1))
        with self.assertRaisesRegex(ValueError,'identity'):
            sup._describe('CN',END,row,entry,dict(rec,symbol='000001'),NOW)
        entry['bars'].pop(str(DAYS[10]))
        with self.assertRaisesRegex(ValueError,'incomplete_window'):
            sup._describe('CN',END,row,entry,rec,NOW)

    def test_reads_do_not_replace_complete_primary_or_use_network(self):
        row,entry,rec=fixture()
        s=row['symbol']
        data=dict(market='CN',session_date=str(END),rows=[row])
        with tempfile.TemporaryDirectory() as folder,patch.object(sup.adj,'load',return_value={s:rec}), \
                patch.object(sup.requests,'get') as get:
            sup._write(Path(folder),'CN',END,{s:entry})
            out={s:dict(quality='ok',source='existing')}
            sup.apply(Path(folder),data,END,out,NOW)
            self.assertEqual(out[s]['source'],'existing')
            out[s]['quality']='missing'
            sup.apply(Path(folder),data,END,out,NOW)
            self.assertEqual(out[s]['quality'],'ok')
            self.assertNotIn('existing',out[s]['source'])
            get.assert_not_called()

    def test_reject_wrong_listing_or_trailing_script(self):
        for raw in ('var KLC_KL_00700="abc";','var KLC_KL_01929="abc";unexpected();'):
            with self.assertRaisesRegex(ValueError,'invalid HK'):
                sup._hk_bars(raw,'01929',DAYS)
