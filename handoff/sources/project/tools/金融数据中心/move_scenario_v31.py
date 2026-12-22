"""Counterfactual ROC from the unadjusted endpoints and independent Nasdaq ratios. C only."""
from collections import defaultdict
import csv, gzip
from decimal import Decimal
from study_v31 import M, PINS, read, sha, check, pin, Path, study
from diagnostic_v31 import source
from research_gp_clock import CAL
from research_price_reference import RAW, K
from coverage_v31 import INDEX,ROC
from check_price_v31 import CAT
from center import O

NOTICE=M/'V3.1研究输入/a80eafd3133c6d16/交易所事件与SEC日期比例比对.json'
PRIOR=M/'V3.1研究输入/c52342240b2e2576/ROC两源同池敏感性.json'
A=O/'02_标准化数据/actions/20261213-r1/manifest.json'
RULE=K/'规则与范围.json'
PINS.update({NOTICE:'769df53c850a875a2d1568f90763d6079b24328672b4ab2293078c486b74907a',
 PRIOR:'d39f5a2ca9dc0e448246b9ee08ba98f1e3ae57efe0a353bbef4310de5c5583d5',
 RULE:'1f5b928b10f41c141b83c063aa6f4822fd1cf7bdee61ec94904b5bc6d3932d49',
 CAL:'da2ef1d5961a59f1e42581b83c45fa574de93f42a40255010300a7784040be14',
 A:'d4184d8abd3130fde7c8c1819a6ce83362acc8c5a90cf829c20d91cef5f52254'})


def prepare(db):
    q=db.execute
    source(db,NOTICE,'独立事件证据','ev')
    source(db,NOTICE,'单次事件席位与倍率','changes')
    source(db,PRIOR,'按日同池敏感性','daily')
    with gzip.open(CAL,'rt') as f:
        days=[r['session_date'] for r in csv.DictReader(f)]
    windows=[]
    for sid,code,dt in q("select id,ticker,dt::varchar from ev where exchange_match order by dt").fetchall():
        n=days.index(dt)
        for i in range(n,n+10):
            windows.append((sid,code,dt,days[i-10],days[i]))
    check(len(windows)==120,'windows')
    q('create temp table windows(id varchar,ticker varchar,dt date,t0 date,t1 date,primary key(id,t1))')
    db.executemany('insert into windows values (?,?,?,?,?)',windows)
    act=[pin(Path(p),h) for p,h in read(A)['files'].items()]
    check(not q("""select w.id,w.t1 from windows w left join read_parquet(?) a on w.ticker=a.ticker and
       a.date::date>w.t0 and a.date::date<=w.t1 and a.action in ('split','adrratiosplit')
       group by w.id,w.t1,w.dt having count(a.action)<>1 or min(a.date::date)<>w.dt""",[act]).fetchall(),'other action')
    raws=[]
    refs=read(RULE)['sources']
    for sym in sorted(set(w[1] for w in windows)):
        for mode in ('raw','split'):
            p=RAW.parent/mode/(sym+'.csv')
            pin(p,refs[mode][sym]['sha256'])
            with p.open(encoding='utf-8-sig') as f:
                for idx,row in enumerate(csv.reader(f),1):
                    m,d,y=row[0].split('/')
                    raws.append((sym,mode,f'{y}-{m}-{d}',idx,row[4]))
    q('create temp table tape(ticker varchar,mode varchar,dt date,line_no int,px varchar,primary key(ticker,mode,dt))')
    db.executemany('insert into tape values (?,?,?,?,?)',raws)
    pv=read(PRIOR)['pins']
    for p in (CAT,INDEX,K/'split.parquet'):
        pin(p,pv[str(p)])
    manifest=Path(read(CAT)['price']['path'])
    pin(manifest,pv[str(manifest)])
    paths=[pin(Path(r['path']),pv[r['path']]) for r in read(manifest)['partitions']]
    monthly=[pin(Path(p),pv[p]) for p, in q("""select result from read_parquet(?) where source=?
       and month in (select distinct strftime(t1,'%Y-%m') from windows)""",[str(INDEX),ROC]).fetchall()]
    q("""create temp table prices as select p.source_row_id rid,p.ticker,p.date day0,p.close px,p.closeunadj px_raw,
       r.ref_close::double ref,p.permaticker::int perm from read_parquet(?) p join read_parquet(?) r
       on p.ticker=r.ticker and p.date=r.date::date where p.date in (select t0 from windows union select t1 from windows)
       and r.flags&15=0 and r.ref_close>0 and r.ordinal is not null""",[paths,str(K/'split.parquet')])
    q("""create temp table pool as select r.security_id id,x.ticker,x.day0 t0,y.day0 t1,r.modeled_roc_pct v,
       (y.ref/x.ref-1)*100 alt,x.px p0,y.px p1,x.px_raw u0,y.px_raw u1,x.ref q0,y.ref q1
       from read_parquet(?) r join prices x on x.rid=r.lag_source_row_id join prices y
       on y.rid=r.current_source_row_id and x.ticker=y.ticker and x.perm=y.perm
       where r.observation_date::date in (select t1 from windows) and r.modeled_roc_pct is not null
       and r.security_id='SHARADAR:'||x.perm and x.day0=r.lag_day::date and y.day0=r.observation_date::date""",[monthly])
    check(not q("""select t1 from (select distinct t1 from windows) w join daily d on d.d::date=w.t1
       left join pool p using(t1) group by t1,d.paired having count(p.id)<>paired or count(distinct p.id)<>paired""").fetchall(),'pool')
    q("""create temp table raw_pairs as select w.*,e.denom,e.candidate,e.url,p.* exclude(id,ticker,t0,t1),
       x.px r0,y.px r1,x.line_no l0,y.line_no l1,k.px k0,h.px k1
       from windows w join ev e using(id,dt,ticker) left join pool p using(id,t0,t1,ticker)
       left join tape x on x.ticker=w.ticker and x.dt=w.t0 and x.mode='raw'
       left join tape y on y.ticker=w.ticker and y.dt=w.t1 and y.mode='raw'
       left join tape k on k.ticker=w.ticker and k.dt=w.t0 and k.mode='split'
       left join tape h on h.ticker=w.ticker and h.dt=w.t1 and h.mode='split'""")
    check(q("""select count(*),countif(v is not null and (q0 is distinct from k0::double or q1 is distinct from k1::double or
       abs((p1/p0-1)*100-v)>1e-8)) from raw_pairs""").fetchone()==(120,0),'source values')
    q("""create temp table scenarios as select *,case when v is null then 'OUTSIDE_PAIRED_POOL'
       when r0 is null or r1 is null or r0::double<=0 or r1::double<=0 then 'RAW_UNAVAILABLE'
       else 'DIAGNOSTIC' end state,
       if(state='DIAGNOSTIC',(r1::double/r0::double/denom::double-1)*100,null) revised from raw_pairs""")
    q("""create temp table rankings as with base as (
        select p.id,p.t1,p.v,p.alt,coalesce(c.revised,p.alt) test from pool p left join scenarios c using(id,t1)),
       bothlines as (select b.*,l.variant,l.signum from base b cross join (values ('trend',-1),('reversal',1)) l(variant,signum))
       select id,t1,variant,row_number() over(partition by t1,variant order by v*signum,id) original_rank,
         row_number() over(partition by t1,variant order by alt*signum,id) reference_rank,
         row_number() over(partition by t1,variant order by test*signum,id) event_rank from bothlines""")
    q("""create temp table out0 as select c.*,l.variant,r.original_rank,r.reference_rank,r.event_rank,
       (original_rank<=20)<>(reference_rank<=20) was_changed,
       (original_rank<=20)<>(event_rank<=20) still_changed,'C' research_grade,false released
       from scenarios c cross join (values ('trend'),('reversal')) l(variant)
       left join rankings r on r.id=c.id and r.t1=c.t1 and r.variant=l.variant""")
    check(q("""select count(*),countif(was_changed),countif(released),countif(was_changed and revised is null)
        from out0""").fetchone()==(240,184,0,0),'movement counts')
    check(not q("""select 1 from (select id,t1,variant from out0 where was_changed) a full outer join
       (select id,t1,variant from changes where exchange_match) b using(id,t1,variant)
       where a.id is null or b.id is null""").fetchall(),'exact change keys')
    for r0,r1,n,ret in q('select r0,r1,denom,revised from scenarios where revised is not null').fetchall():
        dec=100*(Decimal(r1)-Decimal(r0)*Decimal(n))/(Decimal(r0)*Decimal(n))
        check(abs(float(dec)-ret)<1e-9,'independent ratio')
    rows=q("""select variant,count(*),count(revised),countif(was_changed),countif(was_changed and not still_changed),
        countif(not was_changed and still_changed),countif(abs(alt-v)>1),countif(abs(revised-v)>1) from out0 group by 1 order by 1""").fetchall()
    return dict(columns=['variant','expected','tested','changed_before','no_longer_changed','newly_changed','before_gt_1pp','after_gt_1pp'],
        cases=[list(x) for x in rows]),[('窗口反事实与前20','out0','variant,t1,id')]


if __name__=='__main__':
    study(__file__,'公告比例与双源席位重算','仅12个已匹配公告，每次完整10个窗口的共同可比样本，按原价增长倍数除以合股股数独立重建参照序列。其余证券保留对照行情。只作差异诊断，未验实际交付、历史资格或成交，不订正供应商原件。',prepare,'03')
