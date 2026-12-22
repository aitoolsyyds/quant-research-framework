"""Recount frozen signal inputs from source batches, without using label files."""
from collections import defaultdict,Counter
from pathlib import Path
from normalize import connect
from center import M,read,check,sha,write,guard,external_output_lock
from research_v31 import register,registry,PLAN,MOM,GP,ROC,NATR

ROOT=M/'V3.1研究分级/d82ed369861f51cd'
REPORT=ROOT/'同池财报线索与独立覆盖.json'
INDEX=PLAN/'首批研究核验-v1/逐批索引.parquet'
SCRIPT=Path(__file__)
LIMITS={MOM:90,GP:80,'equal_weight':80,ROC:98,NATR:90}


def verify(db):
    check(sha(REPORT)=='751b404e04d245c5ded59d587f165e65a28cfc6512f80e6aae16e0499fe9f344','version')
    record=read(REPORT)
    check(sha(INDEX)==record['sources'][str(INDEX)] and registry()['digest']==record['tasks'],'bindings')
    for p,h in record['files'].items():
        check(sha(ROOT/p)==h,'results')
    files=defaultdict(dict)
    for mo,k,p,h in db.execute('select month,source,result,result_sha256 from read_parquet(?)',[str(INDEX)]).fetchall():
        check(k not in files[mo] and sha(Path(p))==h,'batch')
        files[mo][k]=p
    check(len(files)==132 and all(set(v)=={MOM,GP,ROC,NATR} for v in files.values()),'coverage')
    q=db.execute
    observed=defaultdict(dict)
    seasonal=defaultdict(Counter)
    for mo,paths in sorted(files.items()):
        for a,b,v,w in [(MOM,GP,'modeled_return','modeled_ratio'),(ROC,NATR,'modeled_roc_pct','modeled_natr_pct')]:
            rows=q(f"""select observation_date,count(*),count(distinct security_id),
             count({v}),count({w}),countif({v} is not null and {w} is not null),
             min(l.formula_version),min(r.formula_version),
             countif(l.source_id is distinct from ? or r.source_id is distinct from ?
              or l.release_state is distinct from 'HELD_CLOCK' or r.release_state is distinct from 'HELD_CLOCK'),
             count(distinct l.formula_version),count(distinct r.formula_version)
             from read_parquet(?) l full join read_parquet(?) r using(security_id,observation_date,cutoff_utc)
             group by 1""",[a,b,paths[a],paths[b]]).fetchall()
            for d,n,u,x,y,both,va,vb,bad,na,nb in rows:
                check(d.startswith(mo+'-') and n==u and bad==0 and na==nb==1,'key')
                metrics=[(a,x,va),(b,y,vb)]
                if a==MOM:
                    metrics.append(('equal_weight',both,va+'+'+vb))
                for k,num,version in metrics:
                    alert=num*100<LIMITS[k]*n
                    observed[k][d]=[num,n,alert,version]
                    seasonal[k][d[5:7]]+=int(alert)
    check(set(observed)==set(record['coverage'])==set(LIMITS),'series')
    for k,values in observed.items():
        check(values==record['coverage'][k]['dates'],k)
    db.read_parquet(str(ROOT/'长线逐键.parquet')).create_view('j')
    db.read_parquet(str(ROOT/'同池财报引用.parquet')).create_view('s')
    check(q("""select count(*),count(distinct(security_id,d)),countif(released or joint_timing_grade!='C')
        from j""").fetchone()==(346942,346942,0),'census')
    q("""create temp table need as select security_id,d,inspected_phase phase,
       unnest(case when inspected_phase='ALTERNATIVE' then earlier_ids else ids end) idx
       from j where inspected_phase is not null""")
    for a,b in [('s','need'),('need','s')]:
        check(not q(f"""select security_id,d,phase,idx from {a} except all
            select security_id,d,phase,idx from {b} limit 1""").fetchall(),'refs')
    check(q("""select countif(index_hint and (modified is null or modified>cutoff
        or modified<sec_received or not on_time)),countif(published is not null or delivered is not null)
        from s""").fetchone()==(0,0),'timing')
    stats=q("""select phase,count(*),sum(n),countif(good=n),countif(idxok=n),countif(late>0),countif(review>0)
       from (select security_id,d,phase,count(*) n,
       countif(variants=1 and not risk and acc is not null and sec_received<=cutoff) good,
       sum(index_hint::int) idxok,countif(sec_received>cutoff) late,countif(risk or variants<>1) review
       from s group by 1,2,3) group by 1 order by 1""").fetchall()
    check([list(r) for r in stats]==record['stats'],'rollup')
    split=q("""select substr(d,6,2),count(*),countif(phase='ANCHOR'),countif(earlier_ids is not null and has_momentum),
       countif(inspected_phase='ALTERNATIVE' and all_indexed) from j group by 1 order by 1""").fetchall()
    return dict(script=sha(SCRIPT),bound=sha(REPORT),batches=528,compared_dates={k:len(v) for k,v in observed.items()},
        warnings=dict(seasonal),monthly_columns=['month','expected','anchor','earlier_with_mom','index_hint'],
        monthly=[list(r) for r in split],scope='核对数值存在性、逐日覆盖、窗口引用和时点线索计数，不独立证明财报可用性或预测效果。',
        applied=0,returns_read=False,formal=False)


if __name__=='__main__':
    p=ROOT.parent/('逐期独立复核-'+sha(SCRIPT)[:16]+'.json')
    guard(p,2<<30)
    with external_output_lock(M/'V3.1分级.lock'),connect() as db:
        result=verify(db)
        if not p.exists():
            write(p,result)
        check(read(p)==result,'receipt')
    register('02','逐期覆盖、同池引用及按月预警复核','PARTIAL',p)
    print(p,sha(p),result['monthly'])
