"""Two-line, fixed-column HKEX quotations with synthetic market values."""
from datetime import date
import unittest
from unittest.mock import MagicMock, patch

import requests

from modules.ingestion import hk_turnover as hk

DAY = date(2026, 12, 24)


def report(body):
    return f'''<pre>DATE: 24 DEC 2026 (THURSDAY)
       MAIN BOARD AND TRADING ONLY STOCKS
<a href="#quotations">QUOTATIONS</a>
*  700 EXAMPLE          HKD  200.50  201.00  203.00   1,500
                             200.00  199.90  198.00   300,000
<a name = "quotations">QUOTATIONS</a>
 CODE  NAME OF STOCK    CUR PRV.CLO./    ASK/    HIGH/      SHARES TRADED/
                            CLOSING      BID     LOW        TURNOVER ($)
{body}
<a name = "sales_all">SALES RECORDS FOR ALL STOCKS</a>
     8 NEXT TABLE       HKD   10.50  10.00   10.00    2,000
                              10.00  10.00   10.00    20,000
</pre>'''.encode()


GOOD = """*    5 TEST &amp; CO        HKD   16.00    16.30    16.50            10,000
                              16.20    16.10    16.10           163,211
   123 NEW STOCK        HKD    -        -        3.01             1,500
</font></pre><pre><font size='1'>                               3.02     3.00     2.99             4,500"""


class HKTurnover(unittest.TestCase):
    def test_section_currency_and_fields(self):
        raw = report(GOOD + """
 80700 SAMPLE-R         CNY    7.01     7.12     7.50             1,000
                               7.06     7.02     7.00             7,271
  9789 SAMPLE-U         USD    7.01     7.12     7.50             1,000
                               7.06     7.02     7.00             7,271
    33 SAMPLE           HKD TRADING SUSPENDED
    34 SAMPLE           HKD    3.00      -        -                   -
                               3.00      -        -                   -
    35 SAMPLE           HKD    3.00     3.12     4.50             1,200
                               3.02     3.01     3.00             1,09
    36 SAMPLE           HKD    3.00     3.12     4.50                 0
                               3.02     3.01     3.00               300
""")
        # Closing prices outside the reported traded range still stand.
        self.assertEqual(hk.parse(raw, DAY), {'00005': (16.20, 163211), '00123': (3.02, 4500)})

    def test_wrong_date_wrong_columns_truncated_and_conflicts(self):
        source = report(GOOD)
        for corrupted in (source.replace(b'24 DEC', b'23 DEC'), source.replace(b'TURNOVER ($)', b'AMOUNT'),
                          source.split(b'<a name = "sales_all">')[0], b'<html>Not Found</html>'):
            self.assertEqual(hk.parse(corrupted, DAY), {})
        duplicate = report(GOOD + '\n' + GOOD.replace('163,211','160,000'))
        self.assertEqual(hk.parse(duplicate, DAY), {'00123': (3.02, 4500)})

    @patch.object(hk.requests, 'get')
    def test_fetch_stops_before_sales_and_copes_with_split_anchor(self, get):
        body = report(GOOD)
        ix = body.index(b'sales_all')+2

        def stream():
            yield body[:ix]
            yield body[ix:]
            self.fail('unexpected request for the rest of the file')

        response = MagicMock()
        get.return_value.__enter__.return_value = response
        response.iter_content.return_value = stream()
        self.assertEqual(hk.fetch(DAY)['00005'], (16.20,163211))
        self.assertTrue(get.call_args.args[0].endswith('/d261224e.htm'))
        self.assertTrue(get.call_args.kwargs['stream'])

    @patch.object(hk.requests, 'get', side_effect=requests.Timeout)
    def test_closed_and_unavailable(self, get):
        self.assertEqual(hk.fetch(date(2026,12,26)), {})
        get.assert_not_called()
        with self.assertLogs(hk.LOG, level='WARNING'):
            self.assertEqual(hk.fetch(DAY), {})
