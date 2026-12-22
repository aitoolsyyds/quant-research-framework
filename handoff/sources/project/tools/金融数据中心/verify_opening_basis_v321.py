"""04. Recompute opening evidence and its overlap with the pre-registered windows. No return inputs."""
import csv
from decimal import Decimal as D, localcontext
from collections import defaultdict
from opening_basis_v321 import (sha,check,read,write,bind,csvfile,record,guard,external_output_lock,M,
    task_check,Path,connect,TemporaryDirectory,BASE,GRID,STOCK,K,TEST,EVENTS,REPLAY,ACTIONS,RAW,OUT,REPORT,CODE)
HERE=Path(__file__).resolve()
DEST=OUT/('逐榜复核-'+sha(HERE)[:12])
AUDIT=DEST/'核验.json'
NAMES={'cm':'长线动量','cg':'长线毛利资产比','eq':'长线等权','up':'短线追涨','down':'短线反转'}
def inputs(db):
    task_check()
    pins={}
    bind(REPORT,'ae42c77ac206e875aaf0ad44b53df0acc68b182f96a31e17eedb379e8b39d533',pins)
    doc=read(REPORT)
    check(sha(CODE)==doc['code'],'source code')
    for path,sig in doc['pins'].items():check(sha(Path(path))==sig,path)
    for n,h in doc['files'].items():bind(OUT/n,h,pins)
    for n,v in [('逐股例外.parquet','source'),('逐期资格检查.parquet','grid')]:
        db.read_parquet(bind(BASE/n,read(GRID)['files'][n],pins)).create_view(v)
    for m,n,v in [(EVENTS,'事件序列','ev'),(REPLAY,'事件敏感性','sx')]:
        db.read_parquet(bind(m.parent/(n+'.parquet'),read(m)['files'][n+'.parquet'],pins)).create_view(v)
    for m,v in [(STOCK,'s'),(ACTIONS,'corp')]:
        files=[k for k in read(m)['files'] if k in doc['pins']]
        check(files and all(doc['pins'][k]==read(m)['files'][k] for k in files),'partitions')
        db.read_parquet(files,hive_partitioning=False).create_view(v)
    for name,v in [('逐日归因','a'),('前20开盘差异','front')]:
        db.read_csv(str(OUT/(name+'.csv')),header=True).create_view(v)
    return pins
def recompute(db):
    q=db.execute
    q("""create temp table legs as select * exclude(p1,p2), t1 dt from source where p1=3
         union all select * exclude(p1,p2),t2 dt from source where p2=3""")
    q("""create temp view daily as select sid,dt,count(*) n,bool_or(r1<=20 or r2<=20 or coalesce(r3<=20,false)) f,
      countif(ver!='原年季混合' and reason='IN_PERIOD' and horizon=1)>0 m,
      countif(ver!='原年季混合' and reason='IN_PERIOD' and horizon=1 and (coalesce(r1,21)<=20 or coalesce(r2,21)<=20 or coalesce(r3,21)<=20))>0 l
      from legs group by all""")
    check(not q("""select 1 from daily full join a using(sid,dt) where n is distinct from links or f is distinct from any_top
          or m is distinct from main or l is distinct from leaders limit 1""").fetchall(),'dates')
    check(not q("""(select * from a where leaders except all select * from front) union all
        (select * from front except all select * from a where leaders)""").fetchall(),'front export')
    es=defaultdict(list)
    for sym,dt,f,st,match in q("""select c.ticker,c.date,c.value,e.step,e.step=x.six_days from corp c
       join ev e on c.ticker=e.ticker and c.date=e.event_day join sx x on e.ticker=x.ticker and e.event_day=x.event_day and e.step=x.step
       where c.action='split' order by c.date""").fetchall():es[sym].append((dt,D(f),st,match))
    check(sum(map(len,es.values()))==13438,'action links')
    rows=q("""select a.ticker,a.dt::varchar,s.open,s.high,s.low,s.close,a.differences,a.residual,a.raw_residual,a.open_exact,
         a.diagnosis,a.n_events,a.adjusted_events,a.leaders from a join s on a.ticker=s.ticker and a.dt::varchar=s.date order by 1,2""").fetchall()
    check(len(rows)==21165,'input')
    targets=defaultdict(set)
    for sym,d,*_ in rows:targets[sym].add(d)
    def lookup(sym,kind):
        found={}
        with (RAW.parent/kind/(sym+'.csv')).open(encoding='ascii') as file:
            for line in file:
                mm,dd,yy=line.partition(',')[0].split('/')
                k=yy+'-'+mm.zfill(2)+'-'+dd.zfill(2)
                if k in targets[sym]:
                    check(k not in found,'duplicate')
                    found[k]=list(map(D,line.split(',')[1:5]))
        return found
    prev=None
    with localcontext() as ctx:
        ctx.prec=140
        for sym,d,o,h,l,c,flags,res,raw,exact,reason,n,changed,top in rows:
            if sym!=prev:
                sp,r=lookup(sym,'split'),lookup(sym,'raw')
                prev=sym
            a=b=D(1)
            valid=confirmed=True
            count=diff=0
            for when,rate,step,stable in es[sym]:
                if d>=when:continue
                count+=1
                a*=rate
                confirmed=confirmed and stable
                if step=='DIFFERENT_STEP':b*=rate;diff+=1
                elif step!='SAME_STEP':valid=False
            def bits(vals,factor):
                return sum(2**i for i,p in enumerate((o,h,l,c)) if not vals[i]*99<=D(p)*factor*100<=vals[i]*101)
            original=bits(sp[d],D(1))
            adj=bits(sp[d],b) if valid else None
            nominal=bits(r[d],a)
            result='多项价格差异超限' if original>1 else '仅开盘价差异超限'
            if not valid:result='事件链未确认'
            elif diff and adj%2==0:result='拆股倍率可解释' if confirmed else '倍率相符但事件待核'
            check((original,adj,nominal,D(o)*a==r[d][0],result,count,diff)==(flags,res,raw,exact,reason,n,changed),(sym,d))
    return len(rows)
def windows(db,td):
    q=db.execute
    q("""create temp table scored as select ver,signal_day,horizon,branch,sid,rnk,
       bool_and(diagnosis='拆股倍率可解释') explained,bool_and(raw_residual%2=0) same_nominal
       from legs join a using(sid,dt) cross join lateral (values
       (case ver when '日线' then 'up' else 'cm' end,r1),(case ver when '日线' then 'down' else 'cg' end,r2),('eq',r3)) v(branch,rnk)
       where ver!='原年季混合' and rnk is not null group by all""")
    q("""create temp table detail as with rec as (select ver,signal_day,horizon,branch,count(*) full_n,
       countif(rnk<=20) front_n,countif(rnk<=20 and not explained) needs,countif(rnk<=20 and not same_nominal) nominal_gap
       from scored group by all)
       select g.*,coalesce(full_n,0) full_n,coalesce(front_n,0) front_n,coalesce(needs,0) needs,
       coalesce(nominal_gap,0) nominal_gap from grid g full join rec using(ver,signal_day,horizon,branch)""")
    check(q("""select count(*),countif(large_diff is distinct from full_n or top_large_diff is distinct from front_n)
       from detail""").fetchone()==(23712,0),'windows mismatch')
    data=q("""select branch,cohort,reason,horizon,count(*),countif(full_n>0),countif(front_n>0),
      countif(front_n>0 and needs=0),countif(needs>0),countif(nominal_gap>0),countif(not base_ok)
      from detail group by all order by branch,cohort,reason,horizon""").fetchall()
    cols='榜单 样本阶段 区间状态 期限 期数 全池开盘差异期数 前20开盘差异期数 前20差异均符合拆股解释期数 前20另有差异期数 前20还原后仍有差异期数 同池基础未通过期数'.split()
    csvfile(td/'五榜影响.csv',[cols]+[[NAMES[k],*r] for k,*r in data])
    q("""copy (select ver,signal_day,horizon,branch,cohort,reason,full_n,front_n,needs,nominal_gap,base_ok
           from detail order by branch,horizon,signal_day) to ? (format csv,header)""",[str(td/'逐期诊断.csv')])
    main=q("""select branch,count(*),countif(front_n>0),countif(front_n>0 and needs=0),countif(needs>0),
       countif(nominal_gap>0),countif(not base_ok),countif(base_ok and needs=0)
       from detail where reason='IN_PERIOD' and horizon=1 group by branch order by branch""").fetchall()
    check(len(main)==5 and all(b==c+d for _,a,b,c,d,*others in main),'totals')
    return {NAMES[k]:list(r) for k,*r in main}
if __name__=='__main__':
    guard(DEST,4<<30)
    with external_output_lock(M/'V3.2.lock'),connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        td=Path(tmp)
        pins=inputs(db)
        n=recompute(db)
        main=windows(db,td)
        audit=dict(code=sha(HERE),pins=pins,files={p.name:sha(p) for p in td.iterdir()},days=n,windows=23712,
          columns='期数 前20有差异 前20差异均符合拆股解释 前20另有差异 前20还原后仍有差异 同池基础未通过 同池基础通过且前20未见其他差异'.split(),
          primary=main,scope='2015–2023 开发和比较段内的月1和日1。后两种口径只解释差异，不能作为更正、实际成交、收益开放或历史用途放行依据。逐期统计不可跨榜相加。各期限、回顾与跨界单列。',
          formal=False,returns_read=False,labels_released=0,applied=0)
        write(td/AUDIT.name,audit)
        if not DEST.exists():td.rename(DEST)
        check(read(AUDIT)==audit and all(sha(DEST/k)==v for k,v in audit['files'].items()),'verification')
        record('04',AUDIT)
        print(AUDIT,sha(AUDIT),main)
