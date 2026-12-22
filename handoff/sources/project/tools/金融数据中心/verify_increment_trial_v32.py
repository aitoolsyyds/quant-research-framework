"""Independent short revision proof. No watch, outcomes or order interface."""
from collections import Counter
from decimal import Decimal as D
from pathlib import Path
from center import M,check,sha,read,write,external_output_lock
from normalize import connect
from trial_v32 import TARGET,task_check,record
from verify_trial_v32 import audit,rows

ROOT = TARGET/'短线增量回放-e6631012540b9234'
PROOF = ROOT/'更新核对.json'
FIELDS = ['收盘','成交量','最低','最高']


def weighted(base, closing, path):
    # Closed form of the Wilder average, no intermediate checkpoint states.
    terms = []
    for c,v,l,h in path:
        check(0 < l <= c <= h and v>=0, 'invalid HLCV')
        terms.append(max(h-l,abs(l-closing),abs(h-closing)))
        closing = c
    q = D(13)/14
    return (base*q**len(path)+sum(tr*q**i/14 for i,tr in enumerate(reversed(terms))))*100/closing


def verify():
    task_check()
    check(sha(PROOF)=='e606004b4f9903084313517d73373026f9c8971d8837541ab415ee2ea84be81b','trial version')
    doc = read(PROOF)
    check(doc['grade']=='C' and not doc['formal'] and
          all(sha(Path(k))==v for k,v in doc['inputs'].items()) and
          all(sha(ROOT/k)==v for k,v in doc['files'].items()) and
          all(sha(Path(__file__).with_name(k))==v for k,v in doc['code'].items()),'bindings')
    source = [Path(p) for p in doc['inputs']]
    folder, = [p.parent for p in source if p.name=='manifest.json' and p.parent.parent==TARGET]
    ref, = [p for p in source if p.name=='short.csv']
    signal = read(folder/'manifest.json')
    boards = audit(folder,signal)
    review = rows(ROOT/'逐股处理.csv')
    risk = rows(ROOT/'逐股风险更新.csv')
    frozen = rows(ref)
    universe = {r['代码']:r['永久ID'] for r in rows(folder/'输入明细.csv')}
    for group in (review,risk,frozen):
        check(len(group)==len(universe)==doc['pool'] and {r['代码']:r['永久ID'] for r in group}==universe,'scope')
    days = signal['days']
    dates = doc['overlap']
    check(days==dates+doc['append'] and len(days)==11 and len(dates)==9,'sessions')
    new = {}
    for path in source:
        if path.stem in days and path.suffix=='.csv':
            for r in rows(path):
                t,d = r['ticker'],r['date']
                if t in universe:
                    check(d==path.stem and (t,d) not in new,'csv')
                    new[t,d]=tuple(D(r[k]) for k in ['close','volume','low','high'])+(r['lastupdated'],)
    prior = [str(p) for p in source if '/stocks/' in str(p) and '/year=2026/' in str(p)]
    master = [str(p) for p in source if '/tickers/' in str(p) and p.suffix=='.parquet']
    with connect() as db:
        pairs = db.execute("""select ticker,min(permaticker) from read_parquet(?) where "table"='stocks'
                            group by ticker having count(*)=1""",[master]).fetchall()
        matching = {t for t,v in pairs if universe.get(t)=='SHARADAR:'+v}
        old = {}
        for t,d,c,v,l,h,u in db.execute("""select ticker,date,close,volume,low,high,lastupdated
                from read_parquet(?) where date between ? and ?""",[prior,dates[0],dates[-1]]).fetchall():
            if t in matching:
                check((t,d) not in old,'duplicate')
                old[t,d] = (D(c),D(v),D(l),D(h),u)
    delta = {}
    labels = Counter()
    for t in matching:
        for d in dates:
            key = t,d
            a,b = old.get(key), new.get(key)
            if a==b:
                continue
            if a and b and a[:4]==b[:4]:
                labels['only_stamp']+=1
                continue
            fields = (['新增' if b else '缺失'] if not a or not b else
                      [k for i,k in enumerate(FIELDS) if a[i]!=b[i]])
            delta[key]='、'.join(fields)
            labels.update(fields)
    evidence = rows(ROOT/'行情差异.csv')
    check(len(evidence)==len(delta)==doc['roc']['changed_keys'] and
          {(x['代码'],x['日期']):x['字段'] for x in evidence}==delta and
          labels['only_stamp']==doc['roc']['stamp_only'],'independent delta')
    refresh = set(universe)-matching | {t for t,d in delta if d in (days[0],days[-1])}
    check(refresh=={x['代码'] for x in review if '重算' in x['ROC处理']} and
          len(refresh)==doc['roc']['recalculated'],'recompute list')
    for key in boards:
        check(not any(x['名次'] for x in rows(folder/(key+'.csv')) if x['代码'] in refresh),'held keys')
    base = read(ROOT/'风险检查点.json')['risk']
    ref = {x['代码']:x for x in frozen}
    top = {s for b in signal['boards'].values() for s in b['top']}
    changes = {}
    errs = []
    for r in risk:
        t = r['代码']
        if t not in base:
            check(not r['更新NATR%'] and not ref[t]['快照NATR14%'] and
                  ref[t]['状态或缺口']==r['风险状态'],'unknown')
            continue
        state = [D(str(v)) for v in base[t]['base']]
        new_path = [new[t,d][:4] for d in days]
        old_path = [old[t,d][:4] for d in dates]+new_path[len(dates):]
        a,b = [weighted(*state,path) for path in (old_path,new_path)]
        errs.extend([abs(a-D(r['未修订对照NATR%'])),abs(b-D(r['更新NATR%'])),abs(b-D(ref[t]['快照NATR14%']))])
        if abs(a-b)>D('0.00000001'):
            changes[t] = float(b-a)
    check(len(base)==doc['natr']['checked'] and len(changes)==doc['natr']['changed_natr']
          and max(errs)<D('0.00000001'),'risk')
    out = dict(parent=sha(PROOF),code=sha(Path(__file__)),grade='C',formal=False,boards=boards,
        matched=len(matching),changes=len(delta),fields=dict(labels),recheck_unscored=sorted(refresh),
        risk=len(base),risk_changes=len(changes),max_error=str(max(errs)),top_count=len(top),
        top_known=len(top & base.keys()),top_changed=sorted(top & changes.keys()),
        scope='同一供应商两个版本。检查点起算状态沿用原件，重叠行情、两榜排序及递推结果另算。未确认独立行情或全池资格。')
    dest=ROOT/('复核-'+out['code'][:12]+'.json')
    if not dest.exists():
        write(dest,out)
    check(read(dest)==out,'result')
    record('03',dest)
    print(dest,sha(dest),out)


if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):
        verify()

