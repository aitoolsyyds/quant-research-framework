"""Reconcile clock-specific input gaps. Later evidence is diagnostic only."""
import csv
from collections import Counter
from datetime import datetime
from decimal import Decimal
from pathlib import Path

from center import M, check, external_output_lock, guard, read, sha, write
from check_watch_inputs_dec16 import DAYS, PINS, ROOT, SRC
from nasdaq_status import SCOPE, locate, parse
from nasdaq_status_check import Grid
from normalize import connect
from watch_actions_dec16 import DIGEST, PRIOR, records


def number(v):
    if not v:
        return None
    x = Decimal(v)
    return x if x.is_finite() else None


def classify(row):
    if row is None:
        return 'missing_row'
    price, volume = number(row['close']), number(row['volume'])
    if price is None or price <= 0:
        return 'invalid_close'
    if volume is None or volume < 0:
        return 'unknown_volume'
    return 'zero_volume' if volume == 0 else 'positive'


def endpoints(data, files):
    days = DAYS['short'][::10]
    matched = [x for x in data['rows'] if x['decision']=='ELIGIBLE_OBSERVED']
    quotes = {}
    for day in days:
        with files[day+'.csv'].open(encoding='utf-8-sig') as fp:
            for i, row in enumerate(csv.DictReader(fp), 2):
                key = row['ticker'], day
                check(row['date']==day and key not in quotes, key)
                quotes[key] = dict(row, record=i)
    rows = {}
    for r in matched:
        symbol = r['symbol']
        pair = [quotes.get((symbol, day)) for day in days]
        states = [classify(q) for q in pair]
        if set(states) & {'missing_row','invalid_close'}:
            case = 'incomplete'
        elif 'unknown_volume' in states:
            case = 'volume_review'
        elif 'zero_volume' in states:
            case = 'zero_with_both_prices'
        else:
            case = 'positive_both'
        check(r['price_present']==(case=='positive_both'),symbol)
        rows[symbol] = dict(id=r['security_id'], state=case, days=states,
            source_records=[q['record'] if q else None for q in pair],
            before_first=[d for d in days if d < r['vendor_first_price_date']],
            after_last=[d for d in days if d > r['vendor_last_price_date']])
    check(len(rows)==len(matched)==len({x['id'] for x in rows.values()}),'short duplicate')
    return dict(days=days, counts=dict(Counter(r['state'] for r in rows.values())),
                by_day={d:dict(Counter(r['days'][j] for r in rows.values())) for j,d in enumerate(days)},
                rows=rows,clock=data['meta']['clock'],status='input_only_no_execution_or_score')


def exchange(cut, sources):
    lo,hi = SCOPE[0]
    history = []
    k,last = 1,None
    while last is None or k<=last:
        path,url = locate(lo,hi,k)
        meta = path.with_suffix('.json')
        info = read(meta)
        check(info['url']==url and info['sha256']==sha(path) and
              datetime.fromisoformat(info['at'])>cut,'exchange late evidence')
        sources[str(path)] = info['sha256']
        sources[str(meta)] = sha(meta)
        body = path.read_text()
        last, rows = parse(body,lo,hi,k,last)
        alt = Grid()
        alt.feed(body)
        check(alt.validate(k,last) and alt.data[1:]==[x[2:] for x in rows],'event replay')
        history.extend(rows)
        k += 1
    return history


def bridge(data, files, sources):
    cut = datetime.fromisoformat(data['meta']['clock'])
    date = str(cut.date())
    lower = str(datetime.fromisoformat(data['meta']['directory']).date())
    events = exchange(cut,sources)
    observed = {r['security_id']:r['symbol'] for r in data['rows'] if r['decision']=='ELIGIBLE_OBSERVED'}
    check(len(observed)==sum(r['decision']=='ELIGIBLE_OBSERVED' for r in data['rows']),'duplicate long')
    check(sha(PRIOR)==DIGEST,'revision digest')
    sources[str(PRIOR)] = DIGEST
    paths = read(PRIOR)['sources']
    ticker,price = [next(p for p in paths if z in p and p.endswith('.parquet'))
                    for z in ('/tickers/', 'year=2026/')]
    for p in (ticker,price):
        check(sha(Path(p))==paths[p],p)
        sources[p]=paths[p]
    with connect() as db:
        # No prices or future returns are selected from the later snapshot.
        result = db.execute("""select 'SHARADAR:'||t.permaticker,t.ticker
            from read_parquet(?) t join read_parquet(?,hive_partitioning=false) p on p.ticker=t.ticker
            where t."table"='stocks' and p.date=? and t.exchange='NASDAQ'
              and t.category in ('Domestic Common Stock','Domestic Common Stock Primary Class')""",
            [ticker,price,date]).fetchall()
    later = dict(result)
    check(len(later)==len(result)==len(set(later.values())),'late duplicate')
    changes = []
    before = {r['security_id']:r for r in data['rows'] if r['security_id'] in later.keys()-observed.keys()}
    actions = [x for x in records(files['actions.zip']) if date<x['date']<=SCOPE[0][1]
               and x['action'] in ('exchangeto','exchangefrom','tickerchangefrom','spacunitseparation')]
    for sid in sorted(observed.keys()|later.keys()):
        original,sym = observed.get(sid),later.get(sid)
        if original==sym:
            continue
        related = [r for r in actions if r['ticker']==sym]
        refs = [r for r in events if r[2]>date and r[3] in (original,sym)]
        reason = 'review'
        if original and sym and any(r['action']=='tickerchangefrom' and r['contraticker']==original for r in related):
            reason = 'later_symbol_change'
        elif not original and sid in before and before[sid]['symbol']==sym and before[sid]['decision']=='EXCLUDED_LISTED_UNIT':
            reason = 'directory_unit'
        elif not original and sym and any(x['action']=='exchangeto' and x['contraname']=='NASDAQ'
                    and any(r[2]==x['date'] and r[5]=='Security Additions' for r in refs) for x in related):
            reason = 'later_nasdaq_entry'
        changes.append(dict(id=sid,original=original,later=sym,reason=reason,actions=related,events=refs,
                            earlier=before.get(sid)))
    bridge_events = [r for r in events if lower<r[2]<=date]
    impacted = [x for x in bridge_events if x[3] in set(observed.values())]
    return dict(clock=data['meta']['clock'],start=lower,matched=len(observed),late_count=len(later),
        both_ids=len(later.keys()&observed.keys()),events=bridge_events,matched_events=impacted,
        change_counts=dict(Counter(x['reason'] for x in changes)),differences=changes,
        status='late_cross_check_only_no_backfill_or_eligibility')


def audit():
    sources = {}
    inputs = {}
    for k,h in PINS.items():
        p = SRC/(k+'.json')
        check(sha(p)==h,k)
        sources[str(p)] = h
        inputs[k] = read(p)
    files = {Path(p).name:Path(p) for p in inputs['short']['sources']}
    for f in ['actions.zip',DAYS['short'][0]+'.csv',DAYS['short'][-1]+'.csv']:
        p = files[f]
        sources[str(p)]=inputs['short']['sources'][str(p)]
        check(sha(p)==sources[str(p)],f)
    short = endpoints(inputs['short'],files)
    long = bridge(inputs['long'],files,sources)
    check(all(sha(Path(p))==h for p,h in sources.items()),'drift')
    return dict(code=sha(Path(__file__)), sources=sources, short=short, long=long,
                formal=False,returns_read=False,qualified=False)


if __name__=='__main__':
    guard(ROOT)
    with external_output_lock(M/'V3.0当期输入.lock'):
        result = audit()
        out = ROOT/('月末证券与短线端点-'+result['code'][:16]+'.json')
        guard(out)
        if not out.exists():
            write(out,result)
        check(read(out)==result,'readback')
        print(out,sha(out))
        print(result['short']['counts'],result['short']['by_day'])
        print(result['long']['change_counts'],len(result['long']['matched_events']))
