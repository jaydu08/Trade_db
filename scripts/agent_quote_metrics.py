"""Same-session stock quote metrics; missing/placeholder zero never becomes turnover."""
import math
from datetime import datetime

CURRENCY={'CN':'CNY','HK':'HKD','US':'USD'}

def finite(value):
    try:return float(value) if not isinstance(value,bool) and math.isfinite(float(value)) else None
    except (TypeError,ValueError):return None

def quote_metrics(market,quote,observed_at,checked_at):
    amount=finite(quote.get('amount'));currency=quote.get('currency') or CURRENCY[market]
    reason=('currency_conflict' if currency!=CURRENCY[market] else 'not_reported_by_quote_provider' if amount is None
            else 'unverified_zero_placeholder' if amount==0 else 'invalid_negative_amount' if amount<0 else None)
    volume=finite(quote.get('volume'));turnover=finite(quote.get('turnover_rate'))
    return dict(amount=amount if not reason else None,amount_unit=CURRENCY[market],amount_quality='observed' if not reason else 'missing',
                amount_missing_reason=reason,amount_reported_value=amount,amount_source=quote.get('provider') or 'trusted quote adapter',
                amount_observed_at=observed_at,amount_source_checked_at=checked_at,
                amount_basis='same quote as validated completed-session price; adapter normalized local currency',
                volume=volume if volume is not None and volume>0 else None,
                turnover_rate=turnover if turnover is not None and turnover>0 else None)

def matched_amount(market,session,row,bar=None,bar_session=None):
    """Prefer exact quote metrics; archived bars must match date, identity and close."""
    amount=finite(row.get('amount'));observed=row.get('amount_observed_at') or row.get('observed_at')
    observed_day=str(observed)[:10] if observed else None
    unit=row.get('amount_unit') or row.get('currency') or CURRENCY[market]
    if amount is not None and amount>0 and observed_day==session and unit==CURRENCY[market]:
        return {k:row.get(k) for k in ('amount','amount_unit','amount_quality','amount_missing_reason','amount_source',
                                      'amount_observed_at','amount_source_checked_at','amount_basis')} | dict(
            amount=amount,amount_unit=CURRENCY[market],amount_quality='observed',amount_missing_reason=None,
            amount_source=row.get('amount_source') or row.get('provider'))
    reason=row.get('amount_missing_reason') or ('wrong_quote_session' if observed_day and observed_day!=session else
            'currency_conflict' if unit!=CURRENCY[market] else 'scan_did_not_preserve_amount' if 'amount' not in row else
            'unverified_zero_placeholder' if amount==0 else 'quote_amount_unavailable')
    if bar is not None and bar_session==session:
        archived=finite(bar['amount']);close=finite(bar['close']);price=finite(row.get('price'))
        if archived is not None and archived>0 and close and price and abs(close-price)<=max(.00001,price*.00001):
            return dict(amount=archived,amount_unit=CURRENCY[market],amount_quality='observed',amount_missing_reason=None,
                        amount_source='TrendDailyBar:'+str(bar['source']),amount_observed_at=session,
                        amount_source_checked_at=bar['updated_at'],amount_basis='same-session exact-symbol bar with matching close')
        reason+='; matching-session bar lacks positive amount or has conflicting close'
    else:reason+='; no exact-symbol same-session amount bar'
    return dict(amount=None,amount_unit=CURRENCY[market],amount_quality='missing',amount_missing_reason=reason,
                amount_source=None,amount_observed_at=None,amount_source_checked_at=None,amount_basis=None)
