"""Offline first-write, replay and same-close migration regressions."""
from contextlib import ExitStack
from datetime import date
import gzip
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from modules.monitor import forward_book as fb
from scripts import update_slow_trend as updater


DAY=date(2026,12,25)


def history():
    return dict(market='CN',session_date=str(DAY),counts=dict(pool=40,sampled=40,quotes=40),
                volume_schema='shares-v2',sector_map={},rows=[
                    dict(symbol=str(600000+i),name='样本',sector='工业',sector_source='本地行业映射',
                         cap=1000,amount=1000+i,prices=[10*(1+(i+2)/3500)**j for j in range(60)],
                         volume=[500+i]*60,amount_timestamp=f'{DAY} 15:01:00',private='SECRET')
                    for i in range(40)])


class SlowPublish(unittest.TestCase):
    def setUp(self):
        stack=ExitStack()
        self.addCleanup(stack.close)
        self.folder=Path(stack.enter_context(TemporaryDirectory()))
        self.path=self.folder/'CN.json'
        self.cache=self.folder/'CN.history.json'
        self.book=self.folder/'research'/'CN'/f'{DAY}.{fb.VERSION}.json.gz'
        self.old=self.book.with_name(f'{DAY}.slow-5.json.gz')
        self.path.write_text('{"session_date":"2026-12-24"}')
        self.cache.write_text(json.dumps(history()))
        stack.enter_context(patch.object(updater,'ROOT',self.folder))
        stack.enter_context(patch.object(updater,'endpoint',return_value=DAY))
        self.gather=stack.enter_context(patch.object(updater,'gather',side_effect=AssertionError('gather')))
        self.normalize=stack.enter_context(patch.object(updater,'normalize_history',wraps=updater.normalize_history))
        self.requests=stack.enter_context(patch('requests.sessions.Session.request',side_effect=AssertionError('network')))
        self.institutional=stack.enter_context(patch.object(updater,'_fetch_institutional',return_value={}))
        self.metrics=stack.enter_context(patch.object(fb,'refresh_metrics'))
        stack.enter_context(patch('modules.monitor.long_window.supplement'))

    def run_update(self):
        updater.update(self.folder,'CN')

    def test_freeze_failure_preserves_both_visible_files(self):
        before=(self.path.read_bytes(),self.cache.read_bytes())
        with patch.object(fb,'_first_write',side_effect=OSError('full')):
            with self.assertRaisesRegex(OSError,'full'):
                self.run_update()
        self.assertFalse(self.book.exists())
        self.assertEqual((self.path.read_bytes(),self.cache.read_bytes()),before)
        self.institutional.assert_called()
        self.metrics.assert_not_called()

    def test_retry_after_each_failed_rename_replays_exact_winner(self):
        original=Path.replace
        for target in (self.cache,self.path):
            def fail(tmp,dest):
                if dest==target:
                    raise OSError('rename interrupted')
                return original(tmp,dest)
            with patch.object(Path,'replace',fail):
                with self.assertRaisesRegex(OSError,'interrupted'):
                    self.run_update()
            self.assertTrue(self.book.is_file())
            self.assertEqual(json.loads(self.path.read_text())['session_date'],'2026-12-24')
            self.metrics.assert_not_called()
        frozen=self.book.read_bytes()
        winner=fb._read(self.book)
        self.assertNotIn('SECRET',json.dumps(winner))
        board,cache=fb.publication(winner)
        self.assertTrue(board['items'])
        with patch.object(updater,'rank',side_effect=AssertionError('must not rerank')):
            self.run_update()
            self.path.write_text('invalid')
            self.cache.unlink()
            self.run_update()
            self.run_update()
        self.assertEqual(json.loads(self.path.read_text()),board)
        self.assertEqual(json.loads(self.cache.read_text()),cache)
        self.assertEqual(self.book.read_bytes(),frozen)
        self.assertEqual(self.metrics.call_count,3)

    def test_bad_freeze_cannot_overwrite_visible_files(self):
        self.run_update()
        before=(self.path.read_bytes(),self.cache.read_bytes())
        doc=fb._read(self.book)
        doc['data']['rows'][0]['amount']+=1
        with gzip.open(self.book,'wt') as stream:
            json.dump(doc,stream)
        with self.assertRaisesRegex(ValueError,'checksum'):
            self.run_update()
        self.assertEqual((self.path.read_bytes(),self.cache.read_bytes()),before)
        self.assertEqual(self.metrics.call_count,1)

    def test_legacy_is_verified_and_never_rewritten(self):
        self.run_update()
        doc=fb._read(self.book)
        doc.pop('publication')
        doc.pop('publication_sha256')
        with gzip.open(self.book,'wt') as stream:
            json.dump(doc,stream)
        original=self.book.read_bytes()
        self.run_update()
        board=json.loads(self.path.read_text())
        board['items'][0]['trend_score']+=1
        self.path.write_text(json.dumps(board))
        with self.assertRaisesRegex(ValueError,'ranking mismatch'):
            self.run_update()
        self.assertEqual(self.book.read_bytes(),original)

    def test_upgrade_uses_absent_and_beyond_top_ten_proofs_and_local_volume(self):
        prior=history()
        prior['rows'][0]['volume']=[.01]*60
        prior.pop('volume_schema')
        proof=dict(key='institution_holding',asof='2026-12-15',delta=1.5,source='test')
        candidates=[dict(symbol=str(600000+i),institution_evidence=None) for i in range(11)]
        candidates.append(dict(symbol='600039',institution_evidence=proof))
        self.old.parent.mkdir(parents=True)
        with gzip.open(self.old,'wt') as stream:
            json.dump(dict(version='slow-5',data=prior,candidates=candidates),stream)
        original=self.old.read_bytes()
        chip=dict(label='机构',tooltip='上期公开记录',key='institution_holding',asof='2026-12-15')
        item=dict(symbol='600039',inst_used=False,inst_label='原标签',inst_token='SECRET',
                  capital_signal_items=[dict(chip,account='SECRET')],capital_signal_score=3,
                  capital_signal_coverage=dict(status='partial',account='SECRET'))
        self.path.write_text(json.dumps(dict(version='slow-5',session_date=str(DAY),market='CN',jump=[item])))
        with patch.object(updater,'rank',wraps=updater.rank) as rank:
            self.run_update()
        self.assertEqual(rank.call_args.kwargs['frozen_proofs'],{r['symbol']:r['institution_evidence'] for r in candidates})
        doc=fb._read(self.book)
        self.assertEqual(doc['data']['rows'][0]['volume'],[500]*60)
        scored={r['symbol']:r['institution_evidence'] for r in doc['candidates']}
        self.assertEqual(scored['600039'],proof)
        self.assertIsNone(scored['600038'])
        shown=next(r for r in json.loads(self.path.read_text())['items'] if r['symbol']=='600039')
        self.assertEqual(shown['capital_signal_items'],[chip])
        self.assertEqual(shown['capital_signal_score'],3)
        self.assertEqual(shown['capital_signal_coverage'],dict(status='partial'))
        self.assertEqual(shown['inst_label'],'原标签')
        self.assertFalse(shown['inst_used'])  # v7 retains dated proof without ranking it.
        self.assertNotIn('SECRET',json.dumps(doc))
        self.assertEqual(self.old.read_bytes(),original)
        self.gather.assert_not_called()
        self.normalize.assert_not_called()
        self.requests.assert_not_called()
        self.institutional.assert_not_called()

    def test_absent_freeze_for_visible_same_version_is_not_recreated(self):
        self.path.write_text(json.dumps(dict(version=fb.VERSION,session_date=str(DAY))))
        with self.assertRaisesRegex(ValueError,'missing its original freeze'):
            self.run_update()
        self.assertFalse(self.book.exists())

    def test_hk_and_us_upgrade_with_local_labels_and_empty_prior_candidates(self):
        day=date(2026,12,24)
        for m in ('HK','US'):
            with self.subTest(market=m):
                history_path=self.folder/f'{m}.history.json'
                prior=self.folder/'research'/m/f'{day}.slow-5.json.gz'
                prior.parent.mkdir(parents=True)
                current=history()
                current.update(market=m,session_date=str(day))
                current.pop('volume_schema')
                labels={}
                for i,row in enumerate(current['rows']):
                    sym=f'{i+1000:05}' if m=='HK' else 'AA'+chr(65+i//10)+chr(65+i%10)
                    row.update(symbol=sym,sector=None,sector_source=None)
                    labels[sym]=['工业','iShares ITOT' if m=='US' else 'iShares MCHI',str(day)]
                history_path.write_text(json.dumps(current))
                with gzip.open(prior,'wt') as stream:
                    json.dump(dict(version='slow-5',data=current,candidates=[]),stream)
                with (patch.object(updater,'endpoint',return_value=day),
                      patch('modules.ingestion.sector_overlay.read',return_value=labels)):
                    updater.update(self.folder,m)
                doc=fb.frozen_session(self.folder,m,day)
                self.assertEqual(doc['data']['sector_map'],labels)
                self.assertTrue(doc['candidates'])
                self.assertTrue(all(r['institution_evidence'] is None for r in doc['candidates']))
                self.assertEqual(doc['data']['counts']['classified'],40)
                self.assertEqual(json.loads((self.folder/f'{m}.json').read_text()),fb.publication(doc)[0])
        self.requests.assert_not_called()
        self.institutional.assert_not_called()
