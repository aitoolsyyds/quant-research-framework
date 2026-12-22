"""Audit existing verified partitions without publishing them."""
from center import O,M,ROOT,V,B,guard,sha,now,read,write,check,external_output_lock
from normalize import connect,quote,verify_partition
from pathlib import Path
import sys,json
from acquire import download
Q=O/'03_数据质量核验'/V
old=ROOT/'因子历史库/公共输入/独立核验/20261212-r1'
def scan(t,i):
    guard(Q)
    Q.mkdir(exist_ok=True,parents=True)
    manifest=O/'02_标准化数据'/t/V/'manifest.json'
    meta=read(manifest)
    check(meta['sha256']==download(t,i,True)['sha256'],'source mismatch')
    verify_partition(meta)
    report=dict(table=t,manifest=sha(manifest),version=V,checked=now(),quality='REVIEW',published=False,checks={},inputs={},outputs={})
    with connect() as d:
        q=d.execute
        def stats(name,sql):
            c=q(sql)
            report['checks'][name]=dict(sql=sql,values=[dict(zip([x[0] for x in c.description],r)) for r in c.fetchall()])
        def bind(name,p):
            report['inputs'][str(p)]=sha(p)
            q(f"create view {name} as select * from read_parquet('{p}',hive_partitioning=false)")
        def export(name,sql):
            dst=Q/(t+'_'+name+'.parquet')
            tmp=dst.with_suffix('.partial')
            q(f"copy ({sql}) to '{tmp}' (format parquet,compression zstd)")
            tmp.replace(dst)
            report['outputs'][str(dst)]=dict(sql=sql,sha256=sha(dst))
        d.read_parquet(list(meta['files']),hive_partitioning=False).create_view('src')
        d.read_parquet(list(meta['files']),hive_partitioning=False).create_view('current_rows')
        stats('Q19','select count(*) as n,'+','.join(f"countif(nullif({quote(c)},'') is null) as {quote(c)}" for c in i['fields'])+' from src')
        if t in ('stocks','funds'):
            names=['open','high','low','close','volume','closeadj','closeunadj']
            q('create view bars as select ticker,date,'+','.join(f'try_cast({quote(n)} as double) as {quote(n)}' for n in names)+' from src')
            bad=' or '.join(f'not coalesce(isfinite({quote(n)}),false)' for n in names)
            stats('Q07',f"""select count(*) as n,countif({bad}) invalid,countif(low>least(open,close) or high<greatest(open,close) or high<low) ohlc,countif(least(low,closeadj,closeunadj)<=0) nonpositive,countif(volume<0) negative_volume,countif(volume=0) zero_volume from bars""")
            export('bar_alerts',f"""select * from bars where {bad} or low>least(open,close) or high<greatest(open,close) or high<low or least(low,closeadj,closeunadj)<=0 or volume<0""")
        if t=='stocks':
            bind('kibot',old/'kibot.parquet')
            stats('Q06',"""select count(*) n,countif(k.cl is not null) comparable_keys,countif(abs(b.close-k.cl)<=0.01) within_cent,countif(abs(b.close-k.cl)>abs(k.cl)*0.01) above_one_percent,countif(k.cl is null) unpaired from bars b left join kibot k using(ticker,date)""")
            export('price_alerts',"""select b.ticker,b.date,b.close,k.cl from bars b join kibot k using(ticker,date) where abs(b.close-k.cl)>abs(k.cl)*0.01""")
        if t=='fundamentals':
            bind('fixes',old/'amount_fixes.parquet')
            stats('Q21',"""select dimension,count(*) n,countif(s.assets::decimal(38,4)=f.old_assets and s.liabilities::decimal(38,4)=f.old_liabilities and s.equity::decimal(38,4)=f.old_equity) unchanged_old,countif(s.ticker is null) missing from fixes f left join src s using(ticker,reportperiod,dimension,date) group by all""")
            stats('Q13',"""select dimension,count(*) n,countif(date<reportperiod) early from src group by all""")
            stats('Q12',"""select countif(abs(try_cast(gp as decimal(38,4))-try_cast(revenue as decimal(38,4))+try_cast(cor as decimal(38,4)))>1) gross_alerts,countif(try_cast(assets as double)<0) negative_assets from src""")
        if t=='tickers':
            stats('Q03',"""select "table",exchange,category,isdelisted,count(*) n,count(distinct permaticker) ids from src group by all""")
        if t=='actions':
            stats('Q09',"""select action,count(*) n,countif(action='split' and coalesce(try_cast(value as double),0)<=0) bad_split from src group by all""")
        prev=B/'clean'/(t+'.parquet')
        if prev.exists():
            bind('prior',prev.resolve())
            keys=','.join(map(quote,i['pk']))
            cols=[c for c in i['fields'] if c not in i['pk']]
            def packed(prefix):return 'row('+','.join(prefix+'.'+quote(c) for c in cols)+')'
            k=quote(i['pk'][0])
            export('changes',f"""select {keys},case when s.{k} is null then 'OLD_ONLY' when p.{k} is null then 'NEW_ONLY' else 'CHANGED' end as state from src s full join prior p using({keys}) where s.{k} is null or p.{k} is null or {packed('s')} is distinct from {packed('p')}""")
            stats('Q20',f"""select state,count(*) n from '{Q}/{t}_changes.parquet' group by all""")
    write(Q/(t+'.json'),report)
    print(t,list(report['checks']),flush=True)
if __name__=='__main__':
    guard()
    with external_output_lock(M/'核验.lock'):
        inv=read(M/'冻结任务.json')
        for t in sys.argv[1:]:scan(t,inv[t])
