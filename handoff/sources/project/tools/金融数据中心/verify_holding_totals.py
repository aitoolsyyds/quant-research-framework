"""Accept the Q16 internal comparison only. Recompute both axes as integer tenths."""
from center import M,O,V,sha,read,guard,check,external_output_lock
from governance import WORK,PLAN,RULE,QUEUE,bind
from evidence import acquisition,save_new,commit
from normalize import connect
from pathlib import Path
from collections import Counter
import csv

def tenth(col):
    return f"""(replace(case when contains({col},'.') then {col} else {col}||'.0' end,'.','')::bigint)"""
def verify():
    guard(WORK,8<<30)
    proof=acquisition()['tables']
    check(bind()==read(PLAN)['binding'],'plan drift')
    src=Path(__file__).with_name('holding_totals.py')
    root=WORK/'机构持仓勾稽'/sha(src)[:16]
    rules=root/'规则与范围.json'
    manifest=root/'分年清单.json'
    index=read(manifest)
    check(index['binding']==sha(rules) and read(rules)['program']==sha(src),'rule binding')
    with QUEUE.open(encoding='utf-8-sig') as f:jobs=[r for r in csv.DictReader(f) if r['parent']=='Q16']
    check(jobs==read(rules)['jobs'] and len(jobs)==3*len(index['files']),'coverage')
    tests=[('0',0),('0.0',0),('1.2',12),('1200',12000),('-0.1',-1)]
    summary={};counter={};quarters=set()
    axes={'holdings_investor':('investorid','holdings'),'holdings_ticker':('ticker','holders')}
    with connect() as db:
        for text,v in tests:
            check(db.execute('select '+tenth('x')+' from (select ? as x)',[text]).fetchall()==[(v,)],'tenths')
        check(db.execute("""select count(*) from (values ('a'),('b')) as a(x)
            anti join (values ('b'),('c')) as b(x) using(x)""").fetchall()==[(1,)],'missing key example')
        check(db.execute('select (abs(14-15)*2<=1+1),(abs(14-16)*2>1+1)').fetchall()==[(True,True)],'precision boundaries')
        for name,digest in sorted(index['files'].items()):
            guard(root,8<<30)
            check(sha(root/name)==digest,'year hash')
            yr=name[:4]
            year=read(root/name)
            check(year['binding']==sha(rules),'scope')
            for j in jobs:
                if Path(j['input']).parent.name!='year='+yr:continue
                check(sha(Path(j['input']))==j['expected_sha256'],'input drift')
                db.read_parquet(j['input'],hive_partitioning=False).create_view(j['dataset'],replace=True)
            qs={r[0] for r in db.execute('select distinct date from holdings').fetchall()}
            check(len(qs)==year['quarters'] and not qs & quarters and all(k[:4]==yr for k in qs),'periods')
            quarters.update(qs)
            for tbl,(key,suffix) in axes.items():
                stats=year['stats'][tbl]
                bins='shr cll put wnt dbt prf fnd und'.split()
                selects=[]
                for prefix in bins:
                    for col,expr in ((suffix,'count(*)'),('units','sum('+tenth('units')+')'),('value','sum('+tenth('value')+')')):
                        selects.append(f"coalesce({expr} filter(where securitytype='{prefix.upper()}'),0) as {prefix}{col}")
                db.execute(f"""create or replace temp table recon as select date,{key},count(*) n,sum({tenth('value')}) v,
                    {','.join(selects)} from holdings group by date,{key}""")
                diffs=[]
                for role in (suffix,'value','units'):
                    terms=[]
                    for prefix in bins:
                        c=prefix+role
                        actual='b.'+c+'::bigint' if role==suffix else tenth('b.'+c)
                        terms.append(f"if(a.{c}<>{actual},1,0)")
                    diffs.append('sum('+'+'.join(terms)+')')
                row=db.execute(f"""select countif(a.date is null),countif(b.date is null),count(b.date),sum(a.n),
                    countif(a.v<>{tenth('b.totalvalue')}),{','.join(diffs)}
                    from recon a full join {tbl} b using(date,{key})""").fetchall()[0]
                labels='summary_only detail_only summary_rows rows total_mismatch count_mismatch value_mismatch units_mismatch'.split()
                check(tuple(stats[k] for k in labels)==row,'independent mismatch '+yr+tbl)
                counter.setdefault(tbl,Counter()).update(stats)
            summary[yr]=digest
            print(yr,year['rows'],flush=True)
    for t,r in counter.items():
        check(r['rows']==proof['holdings']['rows'] and r['summary_rows']==proof[t]['rows'],'totals')
    output=root/'独立复算回读.json'
    result=dict(version=RULE,snapshot=V,plan=sha(PLAN),program=sha(Path(__file__)),source=sha(manifest),years=summary,
        states={j['id']:'PARTIAL' for j in jobs},quarters=len(quarters),tests=7,totals={k:dict(c) for k,c in counter.items()},
        limits='持仓明细与两方向汇总的同源复算。金额、数量差异保留。缺证券主档、申报修订、百分比与舍入口径及 SEC 原件待验收。')
    save_new(output,result)
    commit({k:('PARTIAL',output) for k in result['states']})
    print('Q16',len(jobs),len(quarters),sha(output))
if __name__=='__main__':
    guard()
    with external_output_lock(M/'持仓核验.lock'):verify()
