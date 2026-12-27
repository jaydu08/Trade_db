from datetime import date
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

import requests

from modules.ingestion import turnover_fallback as backup
from modules.ingestion import session_amounts as amounts


DAY = date(2026,12,24)
PREV = date(2026,12,23)
HK_ROW = '2026-12-24,356.800,359.000,361.600,355.800,10113183,3621857088.000'
CN_ROW = '2026-12-24,9.95,10.00,10.20,9.85,1200,1200300.00'


def payload(code,venue,*lines):
    return dict(rc=0,data=dict(code=code,market=venue,klines=list(lines)))


def response(data):
    result = Mock(status_code=200)
    result.json.return_value = data
    return result


class TestTurnoverFallback(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        wait = patch.object(backup.time,'sleep')
        self.addCleanup(wait.stop)
        wait.start()

    def test_hk_quoted_shares_and_currency_guard(self):
        original = payload('00700',116,HK_ROW)
        self.assertEqual(backup._parse('HK','00700',original,{DAY:359}),{DAY:(359,3621857088)})
        for overrides in (dict(market=1),dict(code='80700'),dict(currency='USD'),dict(name='公司-R'),
                          dict(klines=[HK_ROW.replace('10113183','1011318300')])):
            obj = dict(original,data=dict(original['data'],**overrides))
            self.assertFalse(backup._parse('HK','00700',obj,{DAY:359}))
        for code in ('80700','90001','07552','02800','0A700','700'):
            self.assertIsNone(backup._venue('HK',code))

    def test_contradictions_and_units(self):
        self.assertEqual(backup._venue('CN','600519'),1)
        self.assertEqual(backup._venue('CN','000001'),0)
        for code in ('510300','200001','900001','399001','00001'):
            self.assertIsNone(backup._venue('CN',code))
        for line in (CN_ROW.replace('1200,','120000,'), CN_ROW.replace('10.20','9.99'),
                     CN_ROW.replace('1200300.00','nan'), CN_ROW.replace('10.00','10.01'),
                     CN_ROW.replace('1200300.00','0'), CN_ROW.replace(str(DAY),str(PREV)),
                     CN_ROW+',0',None):
            self.assertFalse(backup._parse('CN','600519',payload('600519',1,line),{DAY:10}))
        conflict = payload('600519',1,CN_ROW,CN_ROW.replace('1200300','1200500'),CN_ROW)
        self.assertFalse(backup._parse('CN','600519',conflict,{DAY:10}))

    def test_fill_missing_only_and_skip_persisted_rows(self):
        panel = {'000001':{DAY:(10,None),PREV:(10,419)},
                 '600519':{DAY:(10,None),PREV:(10,None)},
                 '300001':{DAY:(None,None),date(2026,10,1):(10,None),date(2026,12,25):(10,None)}}
        amounts.store(self.root,'CN',DAY,{'600519':(10,5000)},amounts.PRIMARY['CN'],full=False)
        prev = CN_ROW.replace(str(DAY),str(PREV))
        with patch.object(backup.requests,'get',side_effect=[
                response(payload('000001',0,CN_ROW,prev)),response(payload('600519',1,CN_ROW,prev))]) as get:
            stats = backup.refresh(self.root,'CN',DAY,panel)
            self.assertEqual(stats,dict(requested=2,stored=2,missing_symbols=2,errors=0))
            self.assertEqual(backup.refresh(self.root,'CN',DAY,panel)['requested'],0)
            self.assertEqual(get.call_count,2)
            params = [c.kwargs['params'] for c in get.call_args_list]
            self.assertEqual([p['secid'] for p in params],['0.000001','1.600519'])
            self.assertTrue(all(p['end']=='20261224' and p['fqt']==0 and p['klt']==101 for p in params))
        result = amounts.lookup(self.root,'CN',[DAY,PREV],set(panel))
        self.assertEqual(len(result),3)
        self.assertEqual(result['000001',str(DAY)][:3],(10,1200300,amounts.EM_SOURCE))
        self.assertEqual(result['600519',str(DAY)][:3],(10,5000,amounts.PRIMARY['CN']))
        self.assertFalse(amounts.complete_days(self.root,'CN'))

    def test_request_cap_throttle_and_keep_earlier_success(self):
        panel = {f'6000{i:02}':{DAY:(10,None)} for i in range(25)}
        panel['600519'] = {DAY:(10,None),PREV:(10,None)}
        with patch.object(backup.requests,'get',side_effect=[
                response(payload('600519',1,CN_ROW)), Mock(status_code=429)]) as get:
            stats = backup.refresh(self.root,'CN',DAY,panel)
            self.assertEqual(get.call_args_list[0].kwargs['params']['secid'],'1.600519')
            self.assertEqual((stats['requested'],stats['stored'],stats['errors']),(2,1,1))
        with patch.object(backup.requests,'get',side_effect=requests.Timeout):
            self.assertEqual(backup.refresh(self.root,'CN',DAY,panel,limit=2)['requested'],2)
            self.assertEqual(backup.refresh(self.root,'CN',DAY,panel,limit=100)['requested'],8)
        with patch.object(backup.time,'monotonic',side_effect=[0,0,25]), \
             patch.object(backup.requests,'get',return_value=response(None)) as get:
            self.assertEqual(backup.refresh(self.root,'CN',DAY,panel)['requested'],1)
            self.assertFalse(backup.refresh(self.root,'US',DAY,panel)['requested'])
            self.assertEqual(get.call_count,1)

    def test_thirty_session_boundary(self):
        recent = backup.sessions('HK',DAY,31)
        panel = {'00700':{recent[0]:(359,None),recent[1]:(359,None),DAY:(359,None)},
                 '80700':{DAY:(359,None)}, '00388':{recent[0]:(359,None)}}
        with patch.object(backup.requests,'get',return_value=response(payload(
                '00700',116,HK_ROW,HK_ROW.replace(str(DAY),str(recent[0])),
                HK_ROW.replace(str(DAY),str(recent[1]))))) as get:
            stats = backup.refresh(self.root,'HK',DAY,panel)
            self.assertEqual((stats['requested'],stats['stored']),(1,2))
            self.assertEqual(get.call_args.kwargs['params']['secid'],'116.00700')
