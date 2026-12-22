"""Attribute revisions without amending inputs or inferring continuity from a shared ticker."""
from collections import Counter
from csv import DictReader
from decimal import Decimal
from io import TextIOWrapper
from pathlib import Path
from zipfile import ZipFile
from center import M, guard, check, sha, read, write, external_output_lock
from normalize import connect

ROOT = M/'20261216-watch-r1'
PRIOR = ROOT/'行情版本对账-c2aeddb67b5ac1a0.json'
DIGEST='a5559d0dac872fa05ce258efdd75851f3ede74329ecca9876521aad8dfbac357'


def records(file):
    with ZipFile(file) as z:
        with z.open(z.namelist()[0]) as fp:
            yield from DictReader(TextIOWrapper(fp,encoding='utf-8-sig'))


def analyze():
    check(sha(PRIOR)==DIGEST,'prior drift')
    data=read(PRIOR)
    files={Path(p).name:Path(p) for p in data['sources']}
    for name,h in data['sources'].items():
        check(sha(Path(name))==h,'input changed')
    ids={}
    for r in records(files['tickers.zip']):
        if r['table']=='stocks':
            check(r['permaticker'] not in ids,'duplicate ID')
            ids[r['permaticker']]=r['ticker']
    day='2026-12-01'
    last='2026-12-15'
    subset=[r for r in data['changes'] if r['state']=='gone' or (r['day']==day and 'close' in r['fields'])]
    symbols=set(r['ticker'] for r in subset)
    current=read(files['short.json'])
    observed={r['security_id'].split(':')[-1] for r in current['rows'] if r['decision']=='ELIGIBLE_OBSERVED'}
    all_names=symbols.union(ids[r['old_id']] for r in subset)
    actions=[x for x in records(files['actions.zip']) if day<=x['date']<=last and x['ticker'] in all_names]
    market={}
    for d in data['by_day']:
        with files[d+'.csv'].open(encoding='utf-8-sig') as fp:
            for r in DictReader(fp):
                if r['ticker'] in all_names:
                    market[d,r['ticker']]=Decimal(r['close'])
    with connect() as db:
        old_file,=[p for p in data['sources'] if 'year=2026/' in p and p.endswith('.parquet')]
        early={(d,t):Decimal(c) for d,t,c in db.execute("""select date,ticker,close from read_parquet(?,hive_partitioning=false)
            where date=any(?) and ticker=any(?)""",[old_file,list(data['by_day']),sorted(symbols)]).fetchall()}
    evidence=[]
    for r in subset:
        old=r['ticker'];d=r['day']; new=ids[r['old_id']]
        row=dict(day=d,prior_symbol=old,new_symbol=new,permaticker=r['old_id'],
                 in_short_intersection=r['old_id'] in observed,prior_symbol_reassigned=bool(r['new_id'] and r['new_id']!=r['old_id']))
        if r['state']=='gone':
            links=[x for x in actions if x['ticker']==new and x['contraticker']==old]
            row.update(events=links,replacement_located=(d,new) in market)
            if any(x['action']=='spacunitseparation' for x in links):
                row['status']='unit_separation_hold'
            elif any(x['action']=='tickerchangefrom' for x in links):
                row['status']='rename_verify_continuity'
            else:
                row['status']='unexplained_symbol'
        else:
            splits=[x for x in actions if x['ticker']==new and x['action']=='split' and d<x['date']<=last]
            row.update(events=splits,status='split_unresolved')
            if len(splits)==1 and (d,new) in market:
                factor=Decimal(splits[0]['value'])
                # Test rounding to the source's reported 9-decimal split factor only.
                residual=abs(early[d,old]-market[d,new]*factor)
                tol=market[d,new]*Decimal('0.0000000005')
                row.update(residual=str(residual),tolerance=str(tol),
                           status='split_consistent' if residual<=tol else 'residual_review')
        evidence.append(row)
    check(len(evidence)==data['totals']['gone']+sum(r['day']==day and 'close' in r['fields'] for r in data['changes']),'scope')
    return dict(code=sha(Path(__file__)),prior=DIGEST,rows=evidence,counts=dict(Counter(r['status'] for r in evidence)),
                replacements=sum(r.get('replacement_located',False) for r in evidence),
                limits='同一供应商的跨版本和公司行动证据，没有独立确认更正。保留旧身份，禁止自动接续或用当前拆股口径回填旧决策。',
                corrections=0,release=False)


if __name__=='__main__':
    guard(ROOT)
    with external_output_lock(M/'V3.0当期输入.lock'):
        result=analyze()
        path=ROOT/('端点与代码核查-'+result['code'][:16]+'.json')
        if not path.exists():write(path,result)
        check(read(path)==result,'readback')
        print(path,sha(path),result['counts'],result['replacements'])
        print(set((r['prior_symbol'],r['status'],r['in_short_intersection']) for r in result['rows']))
