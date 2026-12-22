"""Verify two input censuses independently. Keep unresolved symbols in the scoped queue."""
import csv
from datetime import datetime
from collections import Counter
from pathlib import Path
from io import TextIOWrapper
from zipfile import ZipFile
import re
from center import M, B, O, guard, sha, read, check, external_output_lock, write
from normalize import connect

ROOT=M/'20261216-watch-r1'
SRC=ROOT/'0d4d56137d246215'
PINS={'long':'071df52474e0db89a054579ef83fe238d2099f7a963ed7f2d3a7e2973afb7a41',
      'short':'b409192d84bf18340b4551583d653598b64983e813aac715da396286109539f7'}
DAYS={'long':'2025-11-28 2025-12-31 2026-01-30 2026-02-27 2026-03-31 2026-04-30 2026-05-29 2026-06-30 2026-07-31 2026-08-31 2026-09-30 2026-10-30'.split(),
      'short':['2026-12-'+s for s in '01 02 03 04 07 08 09 10 11 14 15'.split()]}


def classify(name):
    suffix=name.rpartition(' - ')[2].casefold().strip().rstrip('.')
    if re.fullmatch(r'(?:warrants?|rights?|closed end fund)',suffix):
        return 'explicit_other_instrument'
    if re.fullmatch(r'(?:class [a-z] )?(?:common (?:stock|shares?)|ordinary shares?)',suffix):
        return 'review_common_first'
    return 'product_review'


def check_scope(line):
    file=SRC/(line+'.json')
    check(sha(file)==PINS[line],line)
    data=read(file)
    sources={Path(p):v for p,v in data['sources'].items()}
    for p,h in sources.items():
        check(p.is_relative_to(O.parent) and sha(p)==h,p)
    def find(name):
        (p,)=[p for p in sources if p.name==name]
        return p
    meta=data['meta']; days=DAYS[line]
    check(days==meta['signal_days'],'sessions')
    cut=datetime.fromisoformat(meta['clock'])
    check(max(datetime.fromisoformat(x) for x in meta['received'].values())<=cut,'late')
    with find('nasdaqlisted.txt').open(encoding='utf-8-sig') as f:
        entries=list(csv.DictReader(f,delimiter='|'))
    check(entries.pop()['Symbol'].startswith('File Creation Time:'),'footer')
    directory={x['Symbol']:x for x in entries}
    with ZipFile(find('tickers.zip')) as z:
        with z.open(z.namelist()[0]) as f:
            stocks=[x for x in csv.DictReader(TextIOWrapper(f,encoding='utf-8-sig')) if x['table']=='stocks']
    vendors={x['ticker']:x for x in stocks}
    check(len(stocks)==len(vendors) and len(directory)==len(entries),'duplicated symbol')
    classes={'Domestic Common Stock','Domestic Common Stock Primary Class'}
    live={s for s,v in vendors.items() if v['isdelisted']=='N' and v['exchange']=='NASDAQ' and v['category'] in classes}
    qualified={s:'SHARADAR:'+vendors[s]['permaticker'] for s in live.intersection(directory)
        if all(directory[s][key]=='N' for key in ('ETF','Test Issue','NextShares'))
        and directory[s]['Security Name'].split(' - ')[-1].strip().lower() not in ('unit','units')
        and '0'<vendors[s]['firstpricedate']<=str(cut.date())}
    rows={r['symbol']:r for r in data['rows']}
    check(len(rows)==len(data['rows']) and set(rows)==live.union(directory),'lost symbols')
    check(qualified=={s:r['security_id'] for s,r in rows.items() if r['decision']=='ELIGIBLE_OBSERVED'},'census')
    queue={}
    for s,r in rows.items():
        if r['decision'].startswith('UNKNOWN'):
            kind=classify(directory[s]['Security Name']) if s in directory else 'missing_on_exchange'
            queue[s]=dict(status=kind,raw=r['decision'],security_id=r['security_id'])
    out=dict(eligible_observed=len(qualified),pending=queue,classification_counts=dict(Counter(i['status'] for i in queue.values())))
    if line=='long':
        with connect() as db:
            quotes=db.execute("""select ticker from read_parquet(?) where date=any(?) and
                try_cast(closeadj as double)>0 and coalesce(lastupdated,'')<='2026-11-30'
                group by ticker having count(distinct date)=12""",[str(find('stocks.parquet')),days]).fetchall()
            reports=db.execute("""with eligible as (select *, coalesce(gp,'')<>'' or
                 (coalesce(revenue,'')<>'' and coalesce(cor,'')<>'') flow_ok from read_parquet(?)
                 where dimension in ('ARY','ARQ') and reportperiod between '2024-03-01' and '2026-07-31'
                 and date between '1900-01-01' and '2026-11-30' and coalesce(lastupdated,'')<='2026-11-30')
                 select distinct ticker from (select ticker,dimension from eligible where flow_ok group by all
                 having count(*) filter(where reportperiod>='2025-05-01' and try_cast(assets as double)>0)>0
                 and (dimension='ARY' or count(distinct reportperiod)>=4))""",[str(find('fundamentals.parquet'))]).fetchall()
        price={x[0] for x in quotes}; report={x[0] for x in reports}
        check(all((s in report)==rows[s]['report_present'] for s in qualified),'reports')
        out['both_fields']=len(price.intersection(report,qualified))
    else:
        price=set(qualified)
        diagnostics=Counter()
        for d in days:
            with find(d+'.csv').open(encoding='utf-8-sig') as f:
                rr=list(csv.DictReader(f))
            check(all(r['date']==d for r in rr) and len(rr)==len(set(r['ticker'] for r in rr)),d)
            if d not in (days[0],days[-1]): continue
            positive={r['ticker'] for r in rr if 0<float(r['low'] or 0)<=float(r['close'] or 0)<=float(r['high'] or 0) and float(r['volume'] or 0)>0}
            price &= positive
            for s in set(qualified)-positive:
                row=next((x for x in rr if x['ticker']==s),None)
                reason='missing' if not row else 'zero_volume' if row['volume'] and float(row['volume'])==0 else 'other'
                diagnostics[d+'_'+reason]+=1
        out['endpoint_events']=dict(diagnostics)
    check(all((s in price)==rows[s]['price_present'] for s in qualified),'prices')
    out['price_fields']=len(set(qualified)&price)
    check(out.get('both_fields',out['price_fields'])==meta['minimum_present'],'minimum fields')
    return out


if __name__=='__main__':
    guard(ROOT)
    with external_output_lock(M/'V3.0当期输入.lock'):
        results={line:check_scope(line) for line in PINS}
        out=ROOT/('独立复查-'+sha(Path(__file__))[:16]+'.json')
        data=dict(results=results,pins=PINS,code=sha(Path(__file__)),formal=False,returns_read=False,
                  scope='原始目录和证券主档重新取交集、全名单及预检字段复核。产品文字分类只作调查优先级。不签发收盘资格。')
        if not out.exists():write(out,data)
        check(read(out)==data,'readback')
        print(out,sha(out))
        for k,r in results.items():print(k,{a:b for a,b in r.items() if a!='pending'})
