"""Compare two actual frozen boards. No provider calls or reconstruction of old membership."""
from pathlib import Path
import sys
import json
import gzip
from collections import Counter
from datetime import datetime
ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
from modules.monitor.slow_trend import VERSION, BJT, endpoint, TIERS, features

LABEL={'steady':'稳步','jump':'跳涨','swing':'高波动'}


def show(old, new):
    a,b=old['data'],new['data']
    def inputs(book):
        return {r['symbol']:(r['prices'],r['volume'],r['cap'],r['amount']) for r in book['rows']}
    if a['market']!=b['market'] or a['session_date']!=b['session_date'] or inputs(a)!=inputs(b):
        raise ValueError('not identical close, cap and volume inputs')
    if b['legacy']!=[r['symbol'] for r in old['candidates']]:
        raise ValueError('legacy order differs from frozen original')
    def positions(book):
        ranks={}
        counts=Counter()
        for r in book['candidates']:
            group=r['profile']
            counts[group]+=1
            ranks[r['symbol']]=(group,counts[group])
        return ranks,counts
    before,total=positions(old)
    after,counts=positions(new)
    lookup={r['symbol']:r for r in features(b)}
    def place(r):
        if not r:return '未达标'
        return LABEL[r[0]]+str(r[1])+('（榜外）' if r[1]>10 else '')
    def key(r):
        g,n=after.get(r,('absent',0))
        return (['steady','jump','swing','absent'].index(g),n,r)
    def clean(s):
        return str(s).replace('|','／').replace('\n',' ')[:60]
    fmt=lambda r:' / '.join(str(r[k]) for k in LABEL)
    print(f"\n## {a['market']}　{a['session_date']}\n")
    print(f"同池 {len(lookup)} 只，原版 {len(before)} 只达标，新版 {len(after)} 只。新增 {len(after.keys()-before.keys())} 只，退出 {len(before.keys()-after.keys())} 只。")
    print(f"按稳步、跳涨、高波动顺序，原版 {fmt(total)}，新版 {fmt(counts)}。\n")
    print('|代码|名称|旧组内名次|新组内名次|20日 %|60日 %|去最大日 %|上涨段数 / 4|')
    print('|---|---|---|---|---:|---:|---:|---:|')
    for s in sorted(before.keys()|after.keys(),key=key):
        if min(before.get(s,('',11))[1],after.get(s,('',11))[1])>10:
            continue
        r=lookup[s]
        print(f"|{s}|{clean(r['name'])}|{place(before.get(s))}|{place(after.get(s))}|{r['return_20d']:+.2f}|{r['return_60d']:+.2f}|{r['ex_best_pct']:+.2f}|{r['positive_weeks']}|")
    print('\n本期独立扫描\n')
    for t in ('趋势启动','趋势回调','独立走强','独立走弱'):
        hits=[f"{clean(r['name'])}（{r['symbol']}）" for r in b['signals'] if t in r['tags']]
        print(f"- {t} {len(hits)} 只　"+'、'.join(hits))


def main():
    now=datetime.now(BJT)
    print('# 三市场慢趋势同窗对照\n')
    print('旧版 slow-4 和新版 '+VERSION+' 采用同一收盘日、价格、市值及成交数据。逐只比对原始旧榜，并用新版中保留的旧规则复算确认顺序。')
    print('表中包含任一版本各组前十。榜外仍属达标。20 日和 60 日按自然日，去最大日为 20 日窗口剔除涨幅最大的一天后其余交易日的复合收益。上涨段数按最近 20 个交易日分为四段，每五个交易日比较一次。')
    print('独立扫描覆盖同市场有效慢趋势样本，可同时命中多个标签。行情为候选池的价格收益，未统一复权。单次筛选差异无法证明未来收益改善。')
    for m in TIERS:
        end=endpoint(m,now)
        def read(version):
            with gzip.open(ROOT/'data/slow_trend/research'/m/f'{end}.{version}.json.gz','rt') as fp:
                return json.load(fp)
        show(read('slow-4'),read(VERSION))


if __name__=='__main__':
    main()
