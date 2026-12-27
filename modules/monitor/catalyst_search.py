"""Optional scheduled enrichment. Never rerank a stock or publish an unverified link."""
from collections import Counter
import logging
import re
from unicodedata import normalize

from modules.monitor import catalyst_evidence as evidence
from modules.monitor.catalyst_provider import Unavailable
from modules.monitor.daily_catalyst import _symbol, window, needs_context

LOG = logging.getLogger(__name__)
# These sites may require a browser challenge. Prefer an equivalent direct link.
_BROWSER_ONLY = {'同花顺', '英为财情'}


def prefer_direct(event, quote, summary, candidates):
    # Reprints can use full-width punctuation. Store the exact quote from the chosen source.
    if event['source'] in _BROWSER_ONLY and len(quote) >= 18:
        for other in candidates:
            if other['source'] in _BROWSER_ONLY or event['date'] != other['date']:
                continue
            body = other.get('excerpt', '')
            index = normalize('NFKC', body).find(normalize('NFKC', quote))
            if index < 0:
                continue
            original = body[index:index + len(quote)]
            if (normalize('NFKC', original) == normalize('NFKC', quote)
                    and evidence.clean_summary(summary, other['title'] + ' ' + original)):
                return {k: v for k, v in other.items() if k != 'excerpt'}, original
    return event, quote


def selected(provider, context, candidates, translate=False):
    identity=[context['market'],context['symbol'],context['close'],[r['url'] for r in candidates]]
    answer=provider.summarize(identity,context,candidates,translate)
    idx=answer.get('id')
    if type(idx) is not int or not 0<=idx<len(candidates):
        return
    event=candidates[idx].copy()
    body=evidence.compact(event.pop('excerpt',''))
    quote=evidence.compact(answer.get('evidence'))
    if not 6<=len(quote)<=300 or not (quote in event['title'] or quote in body):
        return
    if '非交易' in body and re.search('买入|增持|购入',str(answer.get('summary_zh'))) and '非交易' not in str(answer.get('summary_zh')):
        return
    summary=evidence.clean_summary(answer.get('summary_zh'),event['title']+' '+quote)
    if not summary:
        return
    if not translate:
        event, quote = prefer_direct(event, quote, summary, candidates)
        event['evidence'] = quote
    return dict(event,summary_zh=summary)


def enrich(board, data, provider):
    market, day = board['market'], board['date']
    bounds=window(market,day)
    stats=Counter()
    for row in board['items']:
        sym=_symbol(market,row)
        name=str(row.get('name') or '').strip()
        if not sym or not name or len(name)>110:
            continue
        existing=data['events'].get(sym)
        need_search = not existing or needs_context(existing)
        translate = (existing and market == 'US' and not existing.get('summary_zh')
                     and re.search('[a-zA-Z]{4}', existing['title']))
        if not need_search and not translate:
            continue

        try:
            context = dict(market=market, symbol=sym, name=name, start=bounds[0].isoformat(),
                           close=bounds[1].isoformat(), fund=evidence.is_fund(market, sym, name))
            if need_search:
                candidates = []
                seen = set()
                for attempt in (1, 2):
                    query = evidence.query_for(market, sym, name, bounds, attempt)
                    matches = provider.search(
                        [market, day, sym, name], query,
                        lambda hits: evidence.screen(hits, market, sym, name, bounds))
                    for hit in matches:
                        if hit['url'] not in seen and len(candidates) < 4:
                            candidates.append(hit)
                            seen.add(hit['url'])
                    if len(candidates) >= 4 or any(hit['source'] not in _BROWSER_ONLY for hit in candidates):
                        break
                if not candidates:
                    stats['no_dated_event'] += 1
                else:
                    event = selected(provider, context, candidates)
                    if event and evidence.read_event(event, market, sym, name, bounds):
                        data['events'][sym] = dict(event, name=name, symbol=sym)
                        stats['upgraded' if existing else 'added'] += 1
                        continue
                    stats['rejected'] += 1
            if translate:
                translated = selected(provider, context, [existing], True)
                if translated:
                    data['events'][sym] = translated
                    stats['translated'] += 1
                else:
                    stats['original_title'] += 1
        except Exception as exc:
            code = str(exc) if isinstance(exc, Unavailable) else type(exc).__name__
            stats['unavailable'] += 1
            LOG.warning('daily event supplement unavailable %s %s %s', market, sym, code)
    data['supplement']=dict(stats)
