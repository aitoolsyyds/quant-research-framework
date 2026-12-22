"""Sparse review flags keyed by the complete frozen primary key. No approval implied."""
from quality import Q,old
from center import O,M,V,guard,read,write,check,sha,now,external_output_lock
from normalize import connect,quote,verify_partition
from pathlib import Path
import sys

def rules(t,i):
    checks={'Q02_EMPTY_KEY':' or '.join(f"nullif(trim({quote(k)}),'') is null" for k in i['pk'])}
    if 'date' in i['fields']:checks['Q19_DATE']='try_cast(date as date) is null'
    if {'lastupdated','date'} <= set(i['fields']):checks['Q14_UPDATE']='try_cast(lastupdated as date)<try_cast(date as date) or try_cast(lastupdated as date) is null'
    if t in ('stocks','funds'):
        checks.update(Q07_INVALID=' or '.join(f'not coalesce(isfinite(try_cast({k} as double)),false)' for k in ['open','high','low','close','volume','closeadj','closeunadj']),
            Q07_RANGE='low_n>least(open_n,close_n) or high_n<greatest(open_n,close_n) or high_n<low_n',
            Q07_SIGN='least(low_n,closeadj_n,closeunadj_n)<=0 or volume_n<0',Q07_NO_VOLUME='volume_n=0')
        if t=='stocks':checks['Q06_COMPARE']='price_gap'
    elif t=='fundamentals':
        checks.update(Q12_NEGATIVE='try_cast(assets as double)<0',
            Q12_GP='abs(try_cast(gp as decimal(38,4))-try_cast(revenue as decimal(38,4))+try_cast(cor as decimal(38,4)))>1',
            Q13_PERIOD='try_cast(reportperiod as date) is null or try_cast(date as date)<try_cast(reportperiod as date)',
            Q13_DIMENSION="dimension not in ('ARQ','ARY','ART','MRQ','MRY','MRT')",Q21_AMOUNT='candidate_fix')
    elif t=='actions':checks['Q09_SPLIT']="action='split' and coalesce(try_cast(value as double),0)<=0"
    elif t=='tickers':checks['Q03_ID']="try_cast(permaticker as bigint) is null or nullif(trim(name),'') is null"
    elif t=='descriptions':checks['Q19_DESCRIPTION']="nullif(trim(description),'') is null"
    elif t=='daily':checks['Q15_CAP']='try_cast(marketcap as double)<0'
    elif t=='metrics':checks['Q15_RANGE']='try_cast(low52w as double)>try_cast(high52w as double) or try_cast(low5y as double)>try_cast(high5y as double)'
    elif t=='insiders':checks.update(Q17_DATE='try_cast(transactiondate as date) is null or try_cast(transactiondate as date)>try_cast(date as date)',Q17_PRICE='try_cast(transactionpricepershare as double)<0',Q17_SHARES='try_cast(transactionshares as double) is null')
    elif t=='events':checks['Q19_EVENTS']="nullif(trim(eventcodes),'') is null"
    elif t=='sp500':checks['Q18_REPEAT']="action in ('added','removed') and action=prev_action"
    elif t=='holdings':checks['Q16_AMOUNTS']=' or '.join(f'coalesce(try_cast({k} as double),-1)<0' for k in ['units','value'])
    elif t.startswith('holdings_'):checks['Q16_COUNTS']=' or '.join(f'try_cast({k} as double)<0' for k in i['fields'] if k.endswith(('holders','holdings')))
    return checks

def scan(t,i,ref):
    guard(Q,5*10**9)
    root=Q/'逐条检查'
    root.mkdir(exist_ok=True)
    p=root/(t+'.parquet')
    receipt=p.with_suffix('.json')
    manifest=O/'02_标准化数据'/t/V/'manifest.json'
    meta=read(manifest)
    audit=read(Q/(t+'.json'))
    check(sha(manifest)==audit['manifest'],'manifest')
    verify_partition(meta)
    deps={}
    extra=''
    if t=='stocks':
        alert=Q/'stocks_price_alerts.parquet'
        deps[str(alert)]=sha(alert)
        check(deps[str(alert)]==audit['outputs'][str(alert)]['sha256'],'alerts')
        extra=f", exists(select 1 from '{alert}' b where a.ticker=b.ticker and a.date=b.date) price_gap"
    if t in ('funds','stocks'):
        extra+=''.join(f',try_cast({k} as double) {k}_n' for k in ['open','high','low','close','volume','closeadj','closeunadj'])
    if t=='fundamentals':
        fixes=old/'amount_fixes.parquet'
        deps[str(fixes)]=sha(fixes)
        check(deps[str(fixes)]==audit['inputs'][str(fixes)],'amounts')
        extra=f", exists(select 1 from '{fixes}' b where a.ticker=b.ticker and a.date=b.date and a.dimension=b.dimension and a.reportperiod=b.reportperiod) candidate_fix"
    if t=='sp500':
        extra=", last_value(case when action in ('added','removed') then action end ignore nulls) over(partition by ticker order by date,action rows between unbounded preceding and 1 preceding) prev_action"
    checks=rules(t,i)
    mapping={name:1<<j for j,name in enumerate(checks)}
    binding=dict(catalog=ref['sha256'],manifest=sha(manifest),inputs=deps,checks=checks,extra=extra,pk=i['pk'],program=sha(Path(__file__)))
    if receipt.exists() and p.exists():
        saved=read(receipt)
        if saved['binding']==binding and saved['sha256']==sha(p):return saved
    keys=','.join(map(quote,i['pk']))
    expr='+'.join(f'if(({sql}),{mapping[name]},0)' for name,sql in checks.items())
    with connect() as db:
        q=db.execute
        db.read_parquet(list(meta['files']),hive_partitioning=False).create_view('raw_rows')
        q(f'create temp table flags as select {keys},({expr})::uinteger mask from (select a.*{extra} from raw_rows a)')
        n,bad=q('select count(*),countif(mask>0) from flags').fetchone()
        check(n==meta['rows']==meta['unique_rows'],'unmapped rows')
        tmp=p.with_suffix('.part')
        guard(tmp)
        q(f"copy (select * from flags where mask>0) to '{tmp}' (format parquet,compression zstd)")
        a='(select * from flags where mask>0)'
        b=f"read_parquet('{tmp}')"
        for left,right in [(a,b),(b,a)]:
            check(not q(f'select * from {left} except all select * from {right} limit 1').fetchone(),'round trip')
        counts=q('select '+','.join(f'countif(mask & {bit} <>0)' for bit in mapping.values())+' from '+b).fetchone()
        check(q(f'select count(distinct row({keys})) from {b}').fetchone()[0]==bad,'key collision')
        tmp.replace(p)
    result=dict(binding=binding,file=str(p),sha256=sha(p),rows=n,alerts=bad,pending=n-bad,bits=mapping,counts=dict(zip(mapping,counts)))
    write(receipt,result)
    print(t,n,bad,flush=True)
    return result

def run():
    ref=read(O/'05_检索与数据接口/候选目录.json')
    check(sha(Path(ref['path']))==ref['sha256'],'catalog')
    inv=read(M/'冻结任务.json')
    tables={t:scan(t,inv[t],ref) for t in sorted(inv,key=lambda t:t in ('stocks','daily','holdings'))}
    out=Q/'Q19_row_review.json'
    write(out,dict(catalog=ref['sha256'],at=now(),status='PARTIAL',tables=tables,
        rows=sum(x['rows'] for x in tables.values()),alerts=sum(x['alerts'] for x in tables.values()),
        scope='Sparse full-key flags. Missing from index means pending independent evidence. Flagged rows require review, not necessarily errors. Multiple flags may overlap. No release.'))
    check(read(out)['tables']==tables,'receipt')
if __name__=='__main__':
    guard()
    with external_output_lock(M/'核验.lock'):run()
