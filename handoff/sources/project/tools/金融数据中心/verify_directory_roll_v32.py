"""Independent raw-directory join for 07T, only checks observed snapshots."""
from pathlib import Path
from center import M,check,sha,read,write,external_output_lock
from trial_v32 import TARGET,task_check,record,SRC,PINS,bind
from directory_roll_v32 import EXERCISE
from normalize import connect
from verify_trial_v32 import rows

DIR=TARGET/'目录换池-fd737d38cd01'


def run():
    task_check()
    p=DIR/'目录核对.json'
    check(sha(p)=='b383a137d04a0adde21f394ad2a7a4ca14919ed86ffd83ef1eb2f98b85c4fefe','receipt')
    parent=read(p)
    check(all(sha(Path(n))==h for n,h in parent['inputs'].items()) and
          sha(DIR/'初筛变动.csv')==parent['files']['初筛变动.csv'],'file drift')
    pins={}
    census=[]
    with connect() as db:
        for section,asof in [('long','2026-11-30'),('exercise','2026-12-11'),('short','2026-12-16')]:
            if section=='exercise':
                directory=EXERCISE/'nasdaqlisted.txt'
                vendor=[str(EXERCISE/r['file']) for r in read(EXERCISE/'RECEIPT.json')['files'] if r['file'].endswith('.csv')]
                source="read_csv(?,all_varchar=true)"
                original=rows(EXERCISE/'资格逐股依据.csv')
            else:
                f=SRC/(section+'.json')
                bind(f,PINS[section],pins)
                doc=read(f)
                original=doc['rows']
                directory,=[Path(k) for k in doc['sources'] if k.endswith('/nasdaqlisted.txt')]
                zipfile,=[Path(k) for k in doc['sources'] if k.endswith('/tickers.zip')]
                bind(zipfile,doc['sources'][str(zipfile)],pins)
                import zipfile as z,io,csv
                names=['ticker','permaticker','category','exchange','isdelisted','firstpricedate']
                with z.ZipFile(zipfile) as archive, archive.open(archive.namelist()[0]) as raw:
                    data=[tuple(r[n] for n in names) for r in csv.DictReader(io.TextIOWrapper(raw,encoding='utf-8-sig')) if r['table']=='stocks']
                db.execute('create or replace temp table stock as select '+','.join('unnest(?) as '+n for n in names),
                           [list(x) for x in zip(*data)])
                source='stock'
            q=f"""with stock_rows as (select *,count(*) over(partition by ticker) cnt from {source})
                 select 'SHARADAR:'||permaticker,Symbol,"Security Name" from stock_rows
                 join read_csv(?,delim='|',header=true,all_varchar=true) on ticker=Symbol
                 where cnt=1 and "Test Issue"='N' and ETF='N' and NextShares='N'
                   and exchange='NASDAQ' and isdelisted='N' and firstpricedate<=?
                   and category in ('Domestic Common Stock','Domestic Common Stock Primary Class')"""
            result=db.execute(q,([vendor] if section=='exercise' else [])+[str(directory),asof]).fetchall()
            aligned={s:t for s,t,n in result if not n.lower().endswith((' - unit',' - units'))}
            source_pool={r['security_id']:r['symbol'] for r in original if r['decision']=='ELIGIBLE_OBSERVED'}
            if section=='exercise':
                check({s:t for s,t,n in result}==source_pool and
                      {s:source_pool[s] for s in source_pool.keys()-aligned.keys()}==parent['legacy_units'],'old units')
            else:
                check(aligned==source_pool,'snapshot mismatch')
            census.append(aligned)
    a,b,c=census
    changed={k for k in a.keys()|b.keys()|c.keys() if len({a.get(k),b.get(k),c.get(k)})>1}
    detail=rows(DIR/'初筛变动.csv')
    check({x['永久ID'] for x in detail}==changed|parent['legacy_units'].keys(),'coverage')
    for x in detail:
        key=x['永久ID']
        check([pool.get(key,'') for pool in census]==[x['11月27日代码'],x['12月11日排除单位后'],x['12月15日代码']],'id')
    out=dict(parent=sha(p),code=sha(Path(__file__)),pins=pins,formal=False,grade='C',pools=list(map(len,census)),
             transitions=len(changed),exercise_exceptions=len(parent['legacy_units']),
             scope='独立关联原始股票主档及三份目录。中间公开目录只作变动线索。无实际上市退市日或独立收益证明。')
    dest=DIR/('独立目录复核-'+out['code'][:12]+'.json')
    if not dest.exists():
        write(dest,out)
    check(read(dest)==out,'receipt')
    record('03',dest)
    print(dest,sha(dest),out['pools'],len(changed))


if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):
        run()

