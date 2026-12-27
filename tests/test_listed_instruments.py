import unittest

from modules.listed_instruments import SOURCES, resolve


class ListedInstruments(unittest.TestCase):
    def test_verified_identifiers_with_incomplete_provider_names(self):
        examples = {
            'ETF': ['MSOS','FETH','SILJ'],
            'LEVERAGED_ETF': ['GUSH','DRIP'],
            'CLOSED_END_FUND': ['DXYZ','VCX'],
            'PREFERRED': ['STRC','STRF','STRK','STRD','SMCIP','NFEGP'],
        }
        for kind, names in examples.items():
            for symbol in names:
                for prefix in ('','105.','106.','107.'):
                    record = resolve('US',prefix+symbol.lower(),'STOCK')
                    self.assertEqual(record['asset_type'],kind)
                    self.assertTrue(SOURCES[record['source']].startswith('https://'))
        self.assertIn('ETP', resolve('US','FETH')['source'])

    def test_alias_boundaries_and_common_or_adr_are_not_collapsed(self):
        for symbol, name in [
            ('MSTR','Strategy Inc. Class A'), ('SMCI','Super Micro Computer'),
            ('NFE','New Fortress Energy Inc.'), ('PFBC','Preferred Bank'),
            ('BABA','Alibaba Group American Depositary Shares'),
            ('105.NTES','NetEase Inc ADR'), ('TSM','Depositary Shares'),
            ('BNC','CEA Industries'), ('BRK.B','Berkshire Hathaway'),
            ('106.BRK.A','Class A'), ('BRK-B','Class B'),
            ('APP','AppLovin'), ('ABCDP','Common stock'), ('BULL','Webull Corp'),
            ('SPAC','Inverse Logistics Inc.'), ('XYZ','Realty Income Trust'),
            ('WTF.SILJ','Class'), ('105.FETH.B','Class B'),
            ('888.MSOS',''), ('105.107.GUSH',''), ('HK.07500',''),
        ]:
            self.assertIsNone(resolve('US',symbol,name),symbol)
        for market, symbol in [('HK','STRC'),('CN','VCX'),('CN','007552'),
                               ('US','07552'),('CF','FETH'),('',None),('HK','105.7552')]:
            self.assertIsNone(resolve(market,symbol))

    def test_hk_exact_counters_and_allocation_ranges(self):
        for symbol in ['07552','7552','HK.07500','HK7500','7226.HK','116.07226',
                       '07709','07747','09747','07200','07399','09200','09399',
                       '09500','09799','87200','87599','87701']:
            product = resolve('HK',symbol)
            self.assertEqual(product['asset_type'],'LEVERAGED_ETF')
            self.assertIn('HKEX',product['source'])
        for s in ('02800','03067','03188','03599','09849','83033','41500'):
            self.assertEqual(resolve('HK',s)['asset_type'],'ETF')
        for s in ('04600','84699'):
            self.assertEqual(resolve('HK',s)['asset_type'],'PREFERRED')
        for s in ('00700','80700','02899','0340','03690','06201','07199','07400',
                  '07699','07800','09618','09868','09988','87001','123456'):
            self.assertIsNone(resolve('HK',s),s)

    def test_explicit_instrument_words_not_company_or_underlying(self):
        self.assertEqual(resolve('US','PREF','Preferred Stock ETF')['asset_type'],'ETF')
        self.assertEqual(resolve('US','XYZ','Inverse 2x ETF')['asset_type'],'LEVERAGED_ETF')
        self.assertEqual(resolve('US','XYZ','Closed-end Fund')['asset_type'],'CLOSED_END_FUND')
        self.assertEqual(resolve('US','XYZ.PB','Depositary shares of series B preferred stock')['asset_type'],'PREFERRED')
        self.assertIsNone(resolve('US','FUND','Preferred Stock Fund'))
        self.assertIsNone(resolve('US','NAME','ETFmatic Holdings'))
        self.assertEqual(resolve('CN','510300')['asset_type'],'ETF')
        self.assertEqual(resolve('CN','159000','板块ETF')['asset_type'],'ETF')
        self.assertIsNone(resolve('CN','600519','贵州茅台'))

    def test_existing_explicit_products(self):
        for s in ('105.SPY','SMH','SOXX','TLT','IBIT','GLD','106.QQQ'):
            self.assertEqual(resolve('US',s)['asset_type'],'ETF')
        for s in ('TQQQ','SQQQ','SOXL','SPXS','TSLL','TSLS','FNGD','YANG','107.SOXS'):
            self.assertEqual(resolve('US',s)['asset_type'],'LEVERAGED_ETF')


class IntegratedStockScreenTests(unittest.TestCase):
    def test_stock_identity_agrees_across_exports_and_ranking(self):
        from modules.monitor.slow_trend import equity
        from generate_agent_snapshot import classify_stock_asset
        for market,s,name,kind in (
            ('US','NFLX','Netflix Inc','STOCK'), ('US','MSTR','Strategy','STOCK'),
            ('US','GUSH','Oil','LEVERAGED_ETF'), ('US','STRC','Strategy','PREFERRED'),
            ('US','DXYZ','Destiny','CLOSED_END_FUND'), ('US','MSOS','US Cannabis','ETF'),
            ('HK','07401','普通股','STOCK'), ('HK','07608','普通股','STOCK'),
            ('HK','07500','反向','LEVERAGED_ETF'), ('HK','07226','XL','LEVERAGED_ETF')):
            self.assertEqual(equity(s,name,market),kind=='STOCK',s)
            self.assertEqual(classify_stock_asset(s,name,'STOCK',market)[0],kind,s)
