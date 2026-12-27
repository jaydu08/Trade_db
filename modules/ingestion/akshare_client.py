"""
AkShare API 封装 - 带重试和错误处理
"""
import logging
import time
from typing import Optional, Callable, TypeVar
from functools import wraps
import requests

# 全局 Patch requests 增加默认 timeout 和 User-Agent，防止连接挂死和触发爬虫拦截
_original_request = requests.Session.request
def _patched_request(self, method, url, **kwargs):
    if 'timeout' not in kwargs:
        kwargs['timeout'] = 15
    if 'headers' not in kwargs:
        kwargs['headers'] = {}
    if 'User-Agent' not in kwargs['headers'] and 'user-agent' not in kwargs['headers']:
        kwargs['headers']['User-Agent'] = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36"
    kwargs['headers']['Connection'] = 'close'
    return _original_request(self, method, url, **kwargs)
requests.Session.request = _patched_request

import pandas as pd
import akshare as ak

from config.settings import (
    AKSHARE_RETRY_TIMES,
    AKSHARE_RETRY_DELAY,
    AKSHARE_REQUEST_TIMEOUT,
)
from core.cache import cached

logger = logging.getLogger(__name__)

T = TypeVar("T")


def retry_on_error(
    max_retries: int = AKSHARE_RETRY_TIMES,
    delay: float = AKSHARE_RETRY_DELAY,
) -> Callable[[Callable[..., T]], Callable[..., T]]:
    """
    重试装饰器
    """
    def decorator(func: Callable[..., T]) -> Callable[..., T]:
        @wraps(func)
        def wrapper(*args, **kwargs) -> T:
            last_error: Optional[Exception] = None
            
            for attempt in range(max_retries):
                try:
                    return func(*args, **kwargs)
                except Exception as e:
                    last_error = e
                    logger.warning(
                        f"AkShare call failed (attempt {attempt + 1}/{max_retries}): {e}"
                    )
                    if attempt < max_retries - 1:
                        time.sleep(delay * (attempt + 1))  # 递增延迟
            
            logger.error(f"AkShare call failed after {max_retries} retries: {last_error}")
            raise last_error
        
        return wrapper
    return decorator


class AkShareClient:
    """
    AkShare 客户端封装
    
    提供常用的市场数据获取方法
    """
    
    # ================================================================
    # 股票列表
    # ================================================================
    @staticmethod
    @retry_on_error()
    @cached("ak_stock_info", ttl=3600)  # 缓存1小时
    def get_stock_info_a() -> pd.DataFrame:
        """
        获取 A 股股票列表
        
        Returns:
            DataFrame with columns: 代码, 名称, 上市日期, ...
        """
        logger.info("Fetching A-share stock list...")
        df = ak.stock_info_a_code_name()
        logger.info(f"Fetched {len(df)} A-share stocks")
        return df

    @staticmethod
    @cached("nasdaq_us_asset_universe_v1", ttl=21600)
    def get_us_asset_universe() -> pd.DataFrame:
        """Fetch the current listed US universe without crawling per-symbol pages."""
        url = "https://api.nasdaq.com/api/screener/stocks"
        headers = {
            "Accept": "application/json, text/plain, */*",
            "Origin": "https://www.nasdaq.com",
            "Referer": "https://www.nasdaq.com/",
            "User-Agent": (
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0 Safari/537.36"
            ),
        }
        params = {
            "tableonly": "true",
            "limit": "10000",
            "offset": "0",
            "download": "true",
        }
        resp = requests.get(url, params=params, headers=headers, timeout=30)
        resp.raise_for_status()
        payload = resp.json()
        rows = ((payload.get("data") or {}).get("rows") or [])

        records = []
        seen = set()
        for row in rows:
            symbol = str((row or {}).get("symbol", "") or "").strip().upper()
            name = str((row or {}).get("name", "") or "").strip()
            if not symbol or not name or symbol in seen:
                continue
            seen.add(symbol)
            records.append({
                "symbol": symbol,
                "name": name,
                "ipo_year": str((row or {}).get("ipoyear", "") or "").strip(),
                "sector": str((row or {}).get("sector", "") or "").strip(),
                "industry": str((row or {}).get("industry", "") or "").strip(),
            })

        # A short/blocked response must not replace the established local universe.
        if len(records) < 1000:
            raise RuntimeError(f"Nasdaq universe response is unexpectedly small: {len(records)}")
        logger.info("Fetched %s current US symbols from Nasdaq screener", len(records))
        return pd.DataFrame(records)

    @staticmethod
    def _sina_symbol(symbol: str, market: str) -> str:
        raw = str(symbol or "").strip()
        if market == "CN":
            return f"sh{raw}" if raw.startswith("6") else f"sz{raw}"
        if market == "HK":
            return f"hk{raw}"
        if market == "US":
            parts = raw.split(".", 1)
            ticker = parts[1].strip() if len(parts) == 2 and parts[0] in {"105", "106", "107"} else raw
            return f"gb_{ticker.lower().replace('.', '$')}"
        return raw

    @staticmethod
    def get_realtime_quotes_batch(symbols: list[str], market: str) -> dict[str, dict]:
        """Fetch a small/medium symbol set from Sina in batches."""
        import concurrent.futures

        query_map = {}
        for symbol in symbols or []:
            raw = str(symbol or "").strip()
            if not raw:
                continue
            query_map.setdefault(AkShareClient._sina_symbol(raw, market), raw)
        if not query_map:
            return {}

        sina_symbols = list(query_map)
        batch_size = 300
        batches = [sina_symbols[i:i + batch_size] for i in range(0, len(sina_symbols), batch_size)]

        def _fetch_batch(batch):
            from modules.ingestion.tencent_quote import sina_available, mark_sina_denied
            if not sina_available():
                return []
            try:
                url = "http://hq.sinajs.cn/list=" + ",".join(batch)
                resp = requests.get(
                    url,
                    headers={"Referer": "http://finance.sina.com.cn"},
                    timeout=12,
                )
                if resp.status_code == 403:
                    mark_sina_denied()
                    return []
                resp.raise_for_status()
                resp.encoding = "gbk"
                return resp.text.splitlines()
            except Exception as e:
                logger.debug("Sina quote batch failed: market=%s size=%s err=%s", market, len(batch), e)
                return []

        results = {}
        with concurrent.futures.ThreadPoolExecutor(max_workers=min(3, len(batches))) as executor:
            for text_lines in executor.map(_fetch_batch, batches):
                for line in text_lines:
                    if '=""' in line or '="' not in line:
                        continue
                    try:
                        parts = line.split('="')[1].split('";')[0].split(',')
                        sina_id = line.split('="')[0].split('hq_str_')[1]
                        original = query_map.get(sina_id, "")
                        if not original:
                            continue

                        name = ""
                        price = 0.0
                        pct_chg = 0.0
                        amount = 0.0
                        volume = 0.0
                        timestamp = ""
                        if market == "CN":
                            if len(parts) < 32:
                                continue
                            name = parts[0]
                            prev = float(parts[2] or 0)
                            price = float(parts[3] or 0)
                            volume = float(parts[8] or 0)
                            amount = float(parts[9] or 0)
                            timestamp = f"{parts[30]} {parts[31]}"
                            if prev > 0:
                                pct_chg = round((price - prev) / prev * 100, 4)
                        elif market == "HK":
                            if len(parts) < 19:
                                continue
                            name = parts[1]
                            price = float(parts[6] or 0)
                            pct_chg = float(parts[8] or 0)
                            amount = float(parts[11] or 0)
                            volume = float(parts[12] or 0) if len(parts) > 12 else 0.0
                            timestamp = f"{parts[17]} {parts[18]}"
                        elif market == "US":
                            if len(parts) < 11:
                                continue
                            name = parts[0]
                            price = float(parts[1] or 0)
                            pct_chg = float(parts[2] or 0)
                            timestamp = parts[3]
                            volume = float(parts[10] or 0)
                            amount = volume * price
                        if price <= 0:
                            continue
                        results[original] = {
                            "symbol": original,
                            "name": name,
                            "price": price,
                            "pct_chg": pct_chg,
                            "amount": amount,
                            "volume": volume,
                            "timestamp": timestamp,
                            "provider": "Sina",
                        }
                    except Exception:
                        continue
        missing = [symbol for symbol in query_map.values() if symbol not in results]
        if missing:
            from modules.ingestion.tencent_quote import fetch_quotes
            results.update(fetch_quotes(missing, market))
        return results

    @staticmethod
    def _fetch_bulk_sina(market: str) -> pd.DataFrame:
        """从本地库读取股票列表，分批向新浪请求实时行情"""
        import sqlite3
        import requests
        import concurrent.futures
        
        # 尝试从 meta.db 获取资产列表
        try:
            conn = sqlite3.connect("data/meta.db")
            cursor = conn.cursor()
            cursor.execute("SELECT symbol, name FROM asset WHERE market=?", (market,))
            rows = cursor.fetchall()
            conn.close()
        except:
            return pd.DataFrame()

        if market == "US":
            try:
                current = AkShareClient.get_us_asset_universe()
                known_tickers = {
                    (
                        str(sym or "").split(".", 1)[1].strip().upper()
                        if "." in str(sym or "") and str(sym or "").split(".", 1)[0] in {"105", "106", "107"}
                        else str(sym or "").strip().upper()
                    )
                    for sym, _name in rows
                    if str(sym or "").strip()
                }
                additions = [
                    (str(row.get("symbol", "") or "").strip(), str(row.get("name", "") or "").strip())
                    for _, row in current.iterrows()
                    if str(row.get("symbol", "") or "").strip().upper() not in known_tickers
                ]
                if additions:
                    rows.extend(additions)
                    logger.info("US quote universe augmented with %s newly listed symbols", len(additions))
            except Exception as e:
                logger.warning("US current-universe augmentation failed; using local assets: %s", e)
            
        query_map = {}
        for row in rows:
            sym, name = row[0], row[1]
            if market == "CN":
                s = AkShareClient._sina_symbol(sym, market)
            elif market == "HK":
                s = AkShareClient._sina_symbol(sym, market)
            elif market == "US":
                s = AkShareClient._sina_symbol(sym, market)
            query_map[s] = (sym, name)
            
        sina_symbols = list(query_map.keys())
        batch_size = 400
        batches = [sina_symbols[i:i+batch_size] for i in range(0, len(sina_symbols), batch_size)]
        
        results = []
        def fetch_batch(batch):
            from modules.ingestion.tencent_quote import sina_available, mark_sina_denied
            if not sina_available():
                return []
            try:
                url = "http://hq.sinajs.cn/list=" + ",".join(batch)
                resp = requests.get(url, headers={"Referer": "http://finance.sina.com.cn"}, timeout=10)
                if resp.status_code == 403:
                    mark_sina_denied()
                    return []
                return resp.text.splitlines()
            except: return []
                
        with concurrent.futures.ThreadPoolExecutor(max_workers=5) as executor:
            for text_lines in executor.map(fetch_batch, batches):
                for line in text_lines:
                    if '=""' in line or '="' not in line: continue
                    try:
                        parts = line.split('="')[1].split('";')[0].split(',')
                        s_id = line.split('="')[0].split('hq_str_')[1]
                        sym, name = query_map.get(s_id, ("", ""))
                        if not sym: continue
                        
                        price, pct_chg, amount, turnover = 0.0, 0.0, 0.0, 0.0
                        open_price, high_price, volume = 0.0, 0.0, 0.0
                        
                        if market == "CN":
                            if len(parts) < 32: continue
                            open_price = float(parts[1] or 0)
                            prev = float(parts[2] or 0)
                            price = float(parts[3] or 0)
                            high_price = float(parts[4] or 0)
                            volume = float(parts[8] or 0)
                            amount = float(parts[9] or 0)
                            if prev > 0: pct_chg = round((price - prev) / prev * 100, 2)
                        elif market == "HK":
                            if len(parts) < 12: continue
                            open_price = float(parts[2] or 0) if len(parts) > 2 else 0.0
                            high_price = float(parts[4] or 0) if len(parts) > 4 else 0.0
                            price = float(parts[6] or 0)
                            pct_chg = float(parts[8] or 0)
                            amount = float(parts[11] or 0)
                            volume = float(parts[12] or 0) if len(parts) > 12 else 0.0
                        elif market == "US":
                            if len(parts) < 11: continue
                            price = float(parts[1] or 0)
                            pct_chg = float(parts[2] or 0)
                            open_price = float(parts[5] or 0) if len(parts) > 5 else 0.0
                            high_price = float(parts[6] or 0) if len(parts) > 6 else 0.0
                            volume = float(parts[10] or 0)
                            amount = volume * price
                            
                        results.append({
                            "代码": sym,
                            "名称": name,
                            "最新价": price,
                            "涨跌幅": pct_chg,
                            "成交额": amount,
                            "成交量": volume,
                            "开盘": open_price,
                            "最高": high_price,
                            "换手率": turnover,
                            "行情来源": "Sina",
                            "行情时间": (f"{parts[30]} {parts[31]}" if market == "CN"
                                     else f"{parts[17]} {parts[18]}" if market == "HK" and len(parts) >= 19
                                     else parts[3] if market == "US" else "").replace("/", "-"),
                        })
                    except: continue
                    
        found = {row['代码'] for row in results if row.get('最新价', 0) > 0}
        missing = [sym for sym, _ in query_map.values() if sym not in found]
        if missing:
            from modules.ingestion.tencent_quote import fetch_quotes
            fallback = fetch_quotes(missing, market)
            # Do not let a malformed primary row suppress a valid fallback.
            results = [row for row in results if row.get('最新价', 0) > 0]
            for sym, quote in fallback.items():
                results.append({
                    '代码': sym, '名称': quote['name'], '最新价': quote['price'],
                    '涨跌幅': quote['pct_chg'], '成交额': quote['amount'],
                    '成交量': quote['volume'], '开盘': quote['open'],
                    '最高': quote['high'], '换手率': quote['turnover_rate'],
                    '行情来源': quote['provider'], '行情时间': quote['timestamp'],
                    '行情市值': quote.get('market_cap'),
                })
            logger.warning('Stock quote fallback: market=%s primary=%s Tencent=%s missing=%s',
                           market, len(found), len(fallback), len(missing) - len(fallback))
        return pd.DataFrame(results)

    @staticmethod
    def _pick_first_column(df: pd.DataFrame, candidates: list[str]) -> Optional[str]:
        for col in candidates:
            if col in df.columns:
                return col
        return None

    @staticmethod
    def _to_rank_schema(df: pd.DataFrame) -> pd.DataFrame:
        """
        将不同来源的行情字段统一为 DailyRank 所需口径：
        代码/名称/最新价/涨跌幅/成交额/换手率
        """
        if df is None or df.empty:
            return pd.DataFrame()

        work = df.copy()
        symbol_col = AkShareClient._pick_first_column(work, ["代码", "symbol"])
        name_col = AkShareClient._pick_first_column(work, ["名称", "中文名称", "cname", "name", "英文名称"])
        price_col = AkShareClient._pick_first_column(work, ["最新价", "price"])
        pct_col = AkShareClient._pick_first_column(work, ["涨跌幅", "chg", "changepercent"])
        amount_col = AkShareClient._pick_first_column(work, ["成交额", "amount"])
        volume_col = AkShareClient._pick_first_column(work, ["成交量", "volume"])
        turn_col = AkShareClient._pick_first_column(work, ["换手率", "turnover_rate", "turnover"])

        if not symbol_col or not price_col or not pct_col:
            return pd.DataFrame()

        if not name_col:
            name_col = symbol_col

        if not amount_col:
            if volume_col:
                work["_amount_tmp"] = (
                    pd.to_numeric(work[volume_col], errors="coerce").fillna(0.0)
                    * pd.to_numeric(work[price_col], errors="coerce").fillna(0.0)
                )
            else:
                work["_amount_tmp"] = 0.0
            amount_col = "_amount_tmp"

        if not turn_col:
            work["_turn_tmp"] = 0.0
            turn_col = "_turn_tmp"

        out = pd.DataFrame(
            {
                "代码": work[symbol_col].astype(str).str.strip(),
                "名称": work[name_col].astype(str).str.strip(),
                "最新价": pd.to_numeric(work[price_col], errors="coerce").fillna(0.0),
                "涨跌幅": pd.to_numeric(work[pct_col], errors="coerce").fillna(0.0),
                "成交额": pd.to_numeric(work[amount_col], errors="coerce").fillna(0.0),
                "换手率": pd.to_numeric(work[turn_col], errors="coerce").fillna(0.0),
            }
        )
        return out

    @staticmethod
    @cached("ak_stock_hk", ttl=3600)
    def get_stock_info_hk() -> pd.DataFrame:
        logger.info("Fetching HK stock list using Sina batch...")
        return AkShareClient._fetch_bulk_sina("HK")

    @staticmethod
    @cached("ak_stock_us", ttl=3600)
    def get_stock_info_us() -> pd.DataFrame:
        logger.info("Fetching US stock list using Sina batch...")
        return AkShareClient._fetch_bulk_sina("US")
    
    @staticmethod
    @retry_on_error()
    @cached("ak_stock_sh", ttl=3600)
    def get_stock_info_sh() -> pd.DataFrame:
        """获取上海证券交易所股票列表"""
        logger.info("Fetching Shanghai stock list...")
        df = ak.stock_info_sh_name_code()
        logger.info(f"Fetched {len(df)} SH stocks")
        return df
    
    @staticmethod
    @retry_on_error()
    @cached("ak_stock_sz", ttl=3600)
    def get_stock_info_sz() -> pd.DataFrame:
        """获取深圳证券交易所股票列表"""
        logger.info("Fetching Shenzhen stock list...")
        df = ak.stock_info_sz_name_code()
        logger.info(f"Fetched {len(df)} SZ stocks")
        return df
    
    # ================================================================
    # 概念板块
    # ================================================================
    @staticmethod
    @retry_on_error()
    @cached("ak_concept_board", ttl=3600)
    def get_concept_board_list() -> pd.DataFrame:
        """
        获取东方财富概念板块列表
        
        Returns:
            DataFrame with columns: 排名, 板块名称, 板块代码, ...
        """
        logger.info("Fetching concept board list...")
        df = ak.stock_board_concept_name_em()
        logger.info(f"Fetched {len(df)} concept boards")
        return df
    
    @staticmethod
    @retry_on_error()
    @cached("ak_concept_cons", ttl=3600)
    def get_concept_constituents(board_name: str) -> pd.DataFrame:
        """
        获取概念板块成分股
        
        Args:
            board_name: 板块名称
        
        Returns:
            DataFrame with constituents
        """
        logger.info(f"Fetching constituents for concept: {board_name}")
        df = ak.stock_board_concept_cons_em(symbol=board_name)
        logger.info(f"Fetched {len(df)} constituents for {board_name}")
        return df
    
    # ================================================================
    # 行业板块
    # ================================================================
    @staticmethod
    @retry_on_error()
    @cached("ak_industry_board", ttl=3600)
    def get_industry_board_list() -> pd.DataFrame:
        """
        获取东方财富行业板块列表
        
        Returns:
            DataFrame with columns: 排名, 板块名称, 板块代码, ...
        """
        logger.info("Fetching industry board list...")
        df = ak.stock_board_industry_name_em()
        logger.info(f"Fetched {len(df)} industry boards")
        return df
    
    @staticmethod
    @retry_on_error()
    @cached("ak_industry_cons", ttl=3600)
    def get_industry_constituents(board_name: str) -> pd.DataFrame:
        """
        获取行业板块成分股
        
        Args:
            board_name: 板块名称
        
        Returns:
            DataFrame with constituents
        """
        logger.info(f"Fetching constituents for industry: {board_name}")
        df = ak.stock_board_industry_cons_em(symbol=board_name)
        logger.info(f"Fetched {len(df)} constituents for {board_name}")
        return df
    
    # ================================================================
    # 公司信息
    # ================================================================
    @staticmethod
    @retry_on_error()
    @cached("ak_stock_profile_cninfo", ttl=86400)
    def get_stock_profile_cninfo(symbol: str) -> pd.DataFrame:
        """
        获取个股公司简介（巨潮资讯）
        
        Args:
            symbol: 股票代码
        
        Returns:
            DataFrame with company profile
        """
        logger.info(f"Fetching cninfo profile for: {symbol}")
        try:
            df = ak.stock_profile_cninfo(symbol=symbol)
            return df
        except Exception as e:
            logger.warning(f"Failed to get cninfo profile for {symbol}: {e}")
            return pd.DataFrame()

    @staticmethod
    @retry_on_error()
    @cached("ak_stock_profile_hk", ttl=86400)
    def get_stock_profile_hk(symbol: str) -> pd.DataFrame:
        logger.info(f"Fetching HK profile for: {symbol}")
        # Try new interface for HK profile
        try:
            return ak.stock_hk_company_profile_em(symbol=symbol)
        except Exception as e:
            logger.warning(f"Failed to get HK profile for {symbol}: {e}")
            return pd.DataFrame()

    @staticmethod
    @retry_on_error()
    @cached("ak_stock_profile_us", ttl=86400)
    def get_stock_profile_us(symbol: str) -> pd.DataFrame:
        logger.info(f"Fetching US profile for: {symbol}")
        # Clean symbol for XQ interface (e.g. 105.RXT -> RXT)
        clean_symbol = symbol.split(".")[-1]
        try:
            return ak.stock_individual_basic_info_us_xq(symbol=clean_symbol)
        except Exception as e:
            logger.warning(f"Failed to get US profile for {symbol}: {e}")
            return pd.DataFrame()
    
    @staticmethod
    @retry_on_error()
    @cached("ak_stock_business", ttl=86400)
    def get_stock_business(symbol: str) -> pd.DataFrame:
        """
        获取个股主营业务
        
        Args:
            symbol: 股票代码
        
        Returns:
            DataFrame with business info
        """
        logger.info(f"Fetching business for: {symbol}")
        try:
            df = ak.stock_zyjs_ths(symbol=symbol)
            return df
        except Exception as e:
            logger.warning(f"Failed to get business for {symbol}: {e}")
            return pd.DataFrame()
    
    # ================================================================
    # 财务数据 (深度基本面)
    # ================================================================
    @staticmethod
    @retry_on_error()
    @cached("ak_financial_cn", ttl=86400)
    def get_financial_abstract_cn(symbol: str) -> pd.DataFrame:
        """
        获取 A 股财务摘要 (同花顺)
        包含 ROE, 毛利率, 净利润同比等核心指标
        """
        logger.info(f"Fetching financial abstract for CN: {symbol}")
        try:
            return ak.stock_financial_abstract_ths(symbol=symbol, indicator="按报告期")
        except Exception as e:
            logger.warning(f"Failed to get CN financial for {symbol}: {e}")
            return pd.DataFrame()

    @staticmethod
    @retry_on_error()
    @cached("ak_financial_hk", ttl=86400)
    def get_financial_hk(symbol: str) -> pd.DataFrame:
        """
        获取港股财务报表 (东方财富)
        """
        logger.info(f"Fetching financial report for HK: {symbol}")
        try:
            return ak.stock_financial_hk_report_em(symbol=symbol)
        except Exception as e:
            logger.warning(f"Failed to get HK financial for {symbol}: {e}")
            return pd.DataFrame()

    @staticmethod
    @retry_on_error()
    @cached("ak_financial_us", ttl=86400)
    def get_financial_us(symbol: str) -> pd.DataFrame:
        """
        获取美股财务指标 (雪球)
        """
        logger.info(f"Fetching financial report for US: {symbol}")
        # 雪球格式去头
        clean_symbol = symbol.split(".")[-1]
        try:
            return ak.stock_financial_us_xq(symbol=clean_symbol)
        except Exception as e:
            logger.warning(f"Failed to get US financial for {symbol}: {e}")
            return pd.DataFrame()

    # ================================================================
    # 实时行情 (Sina HQ API 替代方案)
    # ================================================================
    @staticmethod
    def get_realtime_quote_eastmoney(symbol: str, market: str = "CN") -> dict:
        """
        原为东方财富获取实时行情，由于IP被限，替换为新浪行情接口 (兼容原返回格式)。
        """
        import requests

        if market in {'CN', 'HK', 'US'}:
            quotes = AkShareClient.get_realtime_quotes_batch([symbol], market)
            return quotes.get(symbol, {})

        if market == "CF":
            try:
                df = ak.futures_zh_spot(symbol=str(symbol).upper(), market="CF")
                if df is None or df.empty:
                    return {}
                row = df.iloc[0]
                price = float(row.get("current_price", 0) or 0)
                if price <= 0:
                    return {}
                prev = float(row.get("last_settle_price", 0) or row.get("last_close", 0) or 0)
                change = price - prev if prev > 0 else 0.0
                pct_chg = round((change / prev) * 100, 2) if prev > 0 else 0.0
                return {
                    "symbol": str(symbol).upper(),
                    "name": str(row.get("symbol", "") or ""),
                    "price": price,
                    "change": round(change, 4),
                    "pct_chg": pct_chg,
                    "timestamp": str(row.get("time", "") or ""),
                }
            except Exception as e:
                logger.warning(f"CF quote failed for {symbol}: {e}")
                return {}
        
        # 构建 Sina symbol
        sina_symbol = ""
        if market == "CN":
            if symbol.startswith("6"): sina_symbol = f"sh{symbol}"
            else: sina_symbol = f"sz{symbol}"
        elif market == "HK":
            sina_symbol = f"hk{symbol}"
        elif market == "US":
            sina_symbol = f"gb_{symbol.lower().replace('.', '$')}"
            
        url = f"http://hq.sinajs.cn/list={sina_symbol}"
        headers = {"Referer": "http://finance.sina.com.cn"}
        
        try:
            resp = requests.get(url, headers=headers, timeout=10)
            text = resp.text.strip()
            if not text or "=\"\"" in text or "=\"\"," in text:
                return {}
                
            parts = text.split("=\"")[1].split("\";")[0].split(",")
            if len(parts) < 5: return {}
            
            name, price, change, pct_chg, ts = "", 0.0, 0.0, 0.0, ""
            
            if market == "CN":
                if len(parts) < 32: return {}
                name = parts[0]
                prev_close = float(parts[2])
                price = float(parts[3])
                if prev_close > 0:
                    change = price - prev_close
                    pct_chg = round((change / prev_close) * 100, 2)
                ts = f"{parts[30]} {parts[31]}"
            elif market == "HK":
                if len(parts) < 19: return {}
                name = parts[1]
                price = float(parts[6])
                change = float(parts[7])
                pct_chg = float(parts[8])
                ts = f"{parts[17]} {parts[18]}"
            elif market == "US":
                if len(parts) < 6: return {}
                name = parts[0]
                price = float(parts[1])
                pct_chg = float(parts[2])
                ts = parts[3]
                change = float(parts[4])
                
            return {
                "symbol": symbol,
                "name": name,
                "price": price,
                "change": change,
                "pct_chg": pct_chg,
                "timestamp": ts
            }
            
        except Exception as e:
            logger.warning(f"Sina quote failed for {symbol}: {e}")
            
        return {}

    @staticmethod
    @cached("ak_spot", ttl=60)  # 缓存60秒
    def get_realtime_quotes() -> pd.DataFrame:
        """
        [DEPRECATED] 批量轮询已被弃用。
        请针对少量自选池使用 AsyncMarketProber，对全市场榜单使用 get_daily_top_ranks()。
        """
        logger.warning("get_realtime_quotes() is deprecated due to high-frequency polling bans.")
        return pd.DataFrame()

    @staticmethod
    def _distill_ranks(df: pd.DataFrame, top_n: int) -> pd.DataFrame:
        """
        本地精排算法 (Distillation Strategy)
        在取得了全市场粗排数据后，结合量价数据的多个维度（如涨幅、换手率、成交额）
        合成一个综合 Alpha Score，从而筛选出最具资金共识的标的。
        """
        if df.empty or len(df) <= top_n:
            return df
            
        # 为了简单，采用标准化打分体系
        # 提取候选池进行精排
        distillation_pool = df.copy()
        
        # 归一化处理 (Min-Max Scaling)
        for col in ["change_pct", "turnover_rate", "amount"]:
            if col in distillation_pool.columns:
                min_val = distillation_pool[col].min()
                max_val = distillation_pool[col].max()
                if max_val > min_val:
                    distillation_pool[f"{col}_norm"] = (distillation_pool[col] - min_val) / (max_val - min_val)
                else:
                    distillation_pool[f"{col}_norm"] = 0.0

        # 精排打分公式 (可以根据需要调整因子权重)
        # 这里给涨幅40%，换手率（活跃度）40%，成交额（流动性）20% 的权重
        distillation_pool["alpha_score"] = (
            distillation_pool.get("change_pct_norm", 0) * 0.4 +
            distillation_pool.get("turnover_rate_norm", 0) * 0.4 +
            distillation_pool.get("amount_norm", 0) * 0.2
        )
        
        # 按照综合评分精排
        distilled = distillation_pool.sort_values(by="alpha_score", ascending=False).head(top_n)
        return distilled

    @staticmethod
    @retry_on_error()
    @cached("daily_top_ranks", ttl=86400) # 一天只取一次全市场
    def get_daily_top_ranks(market: str = "CN", rank_type: str = "change_pct", top_n: int = 10) -> pd.DataFrame:
        """
        获取每日全市场 Top 排行榜数据
        
        Args:
            market: 市场类型 "CN", "HK", "US"
            rank_type: 排行类型 "change_pct" (涨幅), "amount" (成交额), "turnover" (换手率)
            top_n: 获取前 n 条
            
        Returns:
            DataFrame 包含 symbol, name, price, change_pct, amount, turnover_rate
        """
        logger.info(f"Fetching daily top {top_n} {rank_type} for market: {market}...")
        
        try:
            if market == "CN":
                df = AkShareClient._to_rank_schema(AkShareClient._fetch_bulk_sina("CN"))
            elif market == "HK":
                # HK: 优先新浪批量；失败后回退新浪全市场接口（不走东财）
                df = AkShareClient._to_rank_schema(AkShareClient._fetch_bulk_sina("HK"))
                if df.empty:
                    df = AkShareClient._to_rank_schema(AkShareClient._safe_call(["stock_hk_spot"]))
            elif market == "US":
                # US: 优先新浪批量；失败后回退新浪全市场接口（不走东财）
                df = AkShareClient._to_rank_schema(AkShareClient._fetch_bulk_sina("US"))
                if df.empty:
                    df = AkShareClient._to_rank_schema(AkShareClient._safe_call(["stock_us_spot"]))
            else:
                return pd.DataFrame()
                
            if df.empty:
                return pd.DataFrame()

            symbol_col, name_col, price_col, pct_col, amt_col, turn_col = (
                "代码", "名称", "最新价", "涨跌幅", "成交额", "换手率"
            )
                
            # 清理数据类型
            for col in [price_col, pct_col, amt_col, turn_col]:
                if col in df.columns:
                    df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0.0)
            
            # 排序
            if rank_type == "change_pct":
                sort_col = pct_col
            elif rank_type == "amount":
                sort_col = amt_col
            elif rank_type == "turnover":
                sort_col = turn_col
            else:
                sort_col = pct_col
                
            # 首先进行粗排，截取前 300 名进入精排池
            if sort_col in df.columns:
                df = df.sort_values(by=sort_col, ascending=False).head(300)
            
            # 使用算法精排，选出最终的 Top N
            df = AkShareClient._distill_ranks(df, top_n)
            
            # 标准化输出列
            res = pd.DataFrame({
                "symbol": df[symbol_col],
                "name": df[name_col],
                "price": df[price_col] if price_col in df.columns else 0.0,
                "change_pct": df[pct_col] if pct_col in df.columns else 0.0,
                "amount": df[amt_col] if amt_col in df.columns else 0.0,
                "turnover_rate": df[turn_col] if turn_col in df.columns else 0.0,
            })
            return res
            
        except Exception as e:
            logger.error(f"Failed to fetch daily top ranks for {market}: {e}")
            return pd.DataFrame()

    @staticmethod
    def _safe_call(func_names: list[str], **kwargs) -> pd.DataFrame:
        for name in func_names:
            func = getattr(ak, name, None)
            if func is None:
                continue
            try:
                return func(**kwargs)
            except Exception as e:
                logger.warning(f"AkShare call {name} failed: {e}")
        return pd.DataFrame()
    
    @staticmethod
    @retry_on_error()
    def get_stock_info_global_cls() -> pd.DataFrame:
        """获取财联社全球电报"""
        logger.info("Fetching CLS Global Telegraph...")
        # Note: akshare API might change, ensure we use the correct one
        try:
            return ak.stock_info_global_cls()
        except Exception as e:
            logger.warning(f"Failed to fetch global news: {e}")
            return pd.DataFrame()



# 全局实例
akshare_client = AkShareClient()
