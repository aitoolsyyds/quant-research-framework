"""Map both model clocks, price availability and prior filing exceptions. Read no computed values."""
from pathlib import Path
from tempfile import TemporaryDirectory
import sys
from center import M,V,read,sha,check,guard,external_output_lock
from governance import WORK,PLAN,RULE
from normalize import connect
from evidence import save_new
from incremental_fiscal import QUEUE_GP
from research_span import config,FILES,MASTER,STOCKS,REPORT as AXIS,SRC,VERSION,DELTA,FINAL_REPORT,FISCAL,CLOCK,POLICY as BASE
SCRIPT=Path(__file__)
OUT=WORK/'V2.2研究输入范围'/sha(SCRIPT)[:16]
RESULT=OUT/'首批四项输入对照.json'
POLICY=dict(BASE,目标='按模型原观察日、资格日定位首批四项输入的可见缺口和增量复验。未证明当时可知的不作合格。',
 范围='528份旧试算对应的日频和月末模型键。新增主档、旧未知位置另列。对照旧财报状态，不运行因子或收益。',
 输入='供应商逐日区间复核、历史主档和交易日历，旧模型观察键、财报状态、新版差异和零量行。',
 判断规则='保留原始冻结起点和窗口。报价只按已逐键证实连续的日期边界推定存在，零成交单列，不当作可交易。月末用原月份判定，日频用次交易日判定。财报状态只读旧原因。',
 输出='每年逐观察键保留两项输入状态、各自复验掩码、是否遇零量、资格日主档信息和当时可知缺证。每年独立回读，摘要不计为批准。',
 业务边界='日频A为ROC10，B为NATR14。月频A为MOM12_1，B为GP_AT。PRESENT仅说明原行情行存在。B的财报状态和原因沿用旧试算，不等同于新版本输入状态。',
 独立验收='按独立原包位图核算缺日及起算点，分组核对两项模型原始证券及时间键、增量掩码、历史财报状态。新增历史身份必须另查。',
 失败恢复='年份独立临时目录，完成后回读才能原子登记。断点复用前重验所有来源及对应分区。')
def initialize(db):
    cfg,days=config();axis=read(AXIS)
    check(sha(AXIS)=='8f74acbe0688652fadfc79b3e130464d2b1bf545e5c70341794888eb3f9a0916' and
          all(sha(Path(p))==h for p,h in axis['source'].items()) and
          sha(QUEUE_GP)==read(FISCAL)['queue'] and axis['internal_gaps']==0,'证据')
    periods=FILES/'periods.parquet'
    check(sha(periods)==read(FILES/'区间.json')['files'][periods.name],'历史身份')
    parts=read(SRC/'范围.json')['files']
    check(len(parts)==528 and all(sha(Path(item['scope']['path']))==item['scope']['sha256'] for item in parts.values()),'全部模型键')
    receipts=read(FINAL_REPORT)
    for y,h in receipts['parts'].items():
        p=DELTA/y/'回执.json'
        check(sha(p)==h and sha(p.parent/'复验.parquet')==read(p)['file'],'增量')
    q=db.execute
    q('create temp table cal as select unnest(?) d,unnest(?) i,unnest(?) following_day',[days,list(range(len(days))),days[1:]+['2026-01-02']])
    q("""create temp table ends as with m as (select max(i) i from cal group by left(d,7))
       select i,row_number() over(order by i) n,lag(i,12) over(order by i) l,lag(i) over(order by i) r from m""")
    q("""create temp table span as select permaticker::int id,ticker,lo,hi,start_kind from read_parquet(?) where price_role='stocks'""",[str(MASTER)])
    q("""create temp table periods as select split_part(security_id,':',2)::int id,valid_from,valid_to,
       coalesce(nullif(exchange_hint,''),last_venue) venue,venue_evidence,issue,known_from from read_parquet(?)""",[str(periods)])
    paths=[p for p in read(STOCKS)['files'] if p in axis['source']]
    check(len(paths)==12,'原始分区')
    q("""create temp table z as select id,i from read_parquet(?,hive_partitioning=false) t join span using(ticker)
        join cal on cal.d=t.date where try_cast(t.volume as double)=0""",[paths])
    check(q('select count(*) from z').fetchone()[0]==axis['stats']['zero_volume'],'零量')
    q('create temp table seed_zero as select id,i>=1007 late,min(i) firstzero from z group by all')
    q("""create temp table month_zero as select distinct z.id,b.i from z join ends a using(i)
         join ends b on a.n between b.n-12 and b.n-1""")
    q('create temp table fin(id int,d varchar,mask int)')
    db.executemany('insert into fin values (?,?,?)',[(int(s.split(':')[1]),d,mask) for s,d,_,_,_,mask in read(QUEUE_GP)['rows']])
    return parts,dict(program=sha(SCRIPT),policy=POLICY,manual=VERSION,plan=sha(PLAN),snapshot=V,version=RULE,axis=sha(AXIS),
        inputs={str(p):sha(p) for p in [CLOCK,periods,FINAL_REPORT,FISCAL,QUEUE_GP,SRC/'范围.json']})
def build(db,parts,y,folder,binding):
    q=db.execute
    chosen={k:[v for v in parts.values() if v['lane']==k and v['month'].startswith(y)] for k in ['price188','price77','month56','fiscal']}
    for k,items in chosen.items():
        check(len(items)==12,'月份')
        db.read_parquet([r['scope']['path'] for r in items],hive_partitioning=False).create_view(k,replace=True)
    check(all(sha(Path(v['output']['path']))==v['output']['sha256'] for v in chosen['fiscal']),'财报旧状态')
    db.read_parquet([v['output']['path'] for v in chosen['fiscal']],hive_partitioning=False).create_view('prior_gp',replace=True)
    for first,second in [('price188','price77'),('month56','fiscal'),('month56','prior_gp')]:
        for a,b in [(first,second),(second,first)]:
            check(not q(f"""select security_id,observation_date,cutoff_utc from {a} except all
               select security_id,observation_date,cutoff_utc from {b} limit 1""").fetchall(),'成对键')
    db.read_parquet(str(DELTA/y/'复验.parquet')).create_view('changes',replace=True)
    q("""create or replace temp table population as
        select split_part(security_id,':',2)::int id,observation_date d,cutoff_utc, false monthly,
               null::varchar gp,null::varchar reason from price188 union all
        select split_part(security_id,':',2)::int,observation_date,cutoff_utc,true,numerical_state,reason from prior_gp""")
    q("""create or replace temp table routed as
       with raw as (select p.*, c.i,case when monthly then d else following_day end asof_day,
         if(monthly,m.l,c.i-10) ai,if(monthly,m.r,c.i) bi,if(c.i>=1007,1007,0) seed
         from population p join cal c using(d) left join ends m using(i)),
       flags as (select id,d,purpose='MOM12_1' monthly,coalesce(max(mask) filter(where purpose!='NATR14'),0) am,
          coalesce(max(mask) filter(where purpose='NATR14'),0) bm from changes where purpose!='GP_AT' group by all)
       select r.id,r.d,r.monthly,r.asof_day,r.cutoff_utc,
           case when s.id is null then 'NO_MASTER' when r.asof_day<s.lo then 'BEFORE_FIRST'
             when r.asof_day>s.hi then 'AFTER_LAST' when p.id is null then 'NO_INTERVAL'
             when p.issue<>'' then 'ISSUE' when p.venue<>'NASDAQ' then 'VENUE_REVIEW'
             else p.venue_evidence end identity_hint, nullif(p.known_from,'') known_from,
           case when s.id is null then 'NO_MASTER' when ca.d<s.lo then 'PRIOR_TO_FIRST'
                when cb.d>s.hi then 'AFTER_LAST' else 'PRESENT' end a_state,
           case when r.monthly then r.gp when s.id is null then 'NO_MASTER'
                when cs.d<s.lo then 'SEED_BEFORE_FIRST' when r.d>s.hi then 'AFTER_LAST'
                when r.i-r.seed<14 then 'WARMUP' else 'PRESENT' end b_state,
           r.reason,coalesce(f.am,0)::utinyint a_change,if(r.monthly,coalesce(g.mask,0),coalesce(f.bm,0))::utinyint b_change,
           if(r.monthly,mz.id is not null,za.id is not null or zb.id is not null) a_zero,
           if(r.monthly,null,coalesce(zs.firstzero<=r.i,false)) b_zero
        from raw r join cal ca on ca.i=r.ai join cal cb on cb.i=r.bi join cal cs on cs.i=r.seed
        left join span s on s.id=r.id left join periods p on p.id=r.id and r.asof_day>=p.valid_from and r.asof_day<p.valid_to
        left join flags f on f.id=r.id and r.d=f.d and f.monthly=r.monthly
        left join fin g on r.monthly and g.id=r.id and g.d=r.d
        left join z za on za.id=r.id and za.i=r.ai left join z zb on zb.id=r.id and zb.i=r.bi
        left join seed_zero zs on zs.id=r.id and zs.late=(r.i>=1007)
        left join month_zero mz on mz.id=r.id and mz.i=r.i""")
    expected=sum(r['scope']['rows'] for k in ('price188','month56') for r in chosen[k])
    check(q("""select count(*),count(distinct (id,d,monthly)),count(known_from),
              countif(a_state is null or b_state is null or identity_hint is null) from routed""").fetchone()==(expected,expected,0,0),'逐键分母与已知时间')
    with TemporaryDirectory(dir=OUT) as tmp:
        f=Path(tmp)/'输入状态.parquet'
        q('copy (select * from routed order by monthly,id,d) to ? (format parquet,compression zstd)',[str(f)])
        db.read_parquet(str(f)).create_view('saved',replace=True)
        for a,b in [('saved','routed'),('routed','saved')]:
            check(not q(f'select * from {a} except all select * from {b} limit 1').fetchall(),'落盘差异')
        stats={}
        for tag,expr in [('scope','identity_hint'),('a','a_state'),('b','b_state')]:
            stats[tag]=[list(row) for row in q(f"""select monthly,{expr},count(*),countif(a_change>0),countif(b_change>0),
             countif(a_zero),countif(b_zero) from saved group by all order by 1,2""").fetchall()]
        save_new(f.parent/'摘要.json',dict(year=y,binding=binding,file=sha(f),rows=expected,stats=stats,eligible=False))
        f.parent.rename(folder)
def run(years):
    guard(OUT,5<<30);OUT.mkdir(parents=True,exist_ok=True)
    all_years=list(map(str,range(2015,2026)))
    check(set(years)<=set(all_years),'年度范围')
    with connect() as db:
        parts,ref=initialize(db)
        binding=save_new(OUT/'依据.json',ref);refs={};n=0
        for y in years or all_years:
            guard(OUT,5<<30)
            folder=OUT/y
            if not folder.exists():build(db,parts,y,folder,binding)
            p=folder/'摘要.json';r=read(p)
            check(r['binding']==binding and r['year']==y and sha(folder/'输入状态.parquet')==r['file'],'断点')
            refs[y]=sha(p);n+=r['rows'];print(y,n,flush=True)
    if len(refs)==11:
        check(n==7612689,'原始观察键')
        print(RESULT,save_new(RESULT,dict(binding=binding,parts=refs,rows=n,usage_keys=n*2,eligible=False,applied=0)))
if __name__=='__main__':
    with external_output_lock(M/'金融中心研究范围.lock'):run(sys.argv[1:])
