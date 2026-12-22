"""Locate a cross-sectional price-feed anomaly. Same-day diagnostics only, no change to the study universe."""
from opening_basis_v321 import (M,bind,check,guard,sha,read,write,task_check,external_output_lock,TemporaryDirectory,Path,
    connect,csvfile,record,STOCK,K,RAW,ACTIONS,FIXED,extract,mask,groupby,Counter,hashlib,OUT,REPORT,BASE,GRID)
from verify_quote_triangle_v321 import PROOF,SAVE
from decimal import Decimal as D
from fractions import Fraction as R
import csv
CODE=Path(__file__).resolve()
DEST=SAVE/('同日聚集-'+sha(CODE)[:12])
AUDIT=DEST/'同日复验.json'
DAYS=['2021-04-08','2021-04-09','2021-04-12','2021-04-13','2021-04-14']
def run(db,td):
    task_check()
    pins={}
    bind(PROOF,'1524d7700948fbfcdc782ad0a3425a3b3b4d599a3e2410a2701ca17320543e1c',pins)
    bind(REPORT,'ae42c77ac206e875aaf0ad44b53df0acc68b182f96a31e17eedb379e8b39d533',pins)
    for m in [STOCK,ACTIONS,K/'规则与范围.json',K/'raw.json',GRID]:bind(m,FIXED[m],pins)
    q=db.execute
    db.read_csv(bind(OUT/'逐日归因.csv',read(REPORT)['files']['逐日归因.csv'],pins)).create_view('a')
    db.read_parquet(bind(BASE/'逐股例外.parquet',read(GRID)['files']['逐股例外.parquet'],pins)).create_view('scope')
    db.read_csv(bind(SAVE/'前20逐次追溯.csv',read(PROOF)['files']['前20逐次追溯.csv'],pins)).create_view('prior')
    q("""create temp table signals as select sid,dt,bool_or(least(r1,r2)<=20) top20 from scope,
      lateral(values(t1,p1),(t2,p2)) l(dt,p) where reason='IN_PERIOD' and horizon=1 and freq='short' and p=3 group by all""")
    peaks=q("""select dt::varchar,count(*),countif(raw_residual%2=1),countif(top20 and raw_residual%2=1)
           from signals join a using(sid,dt) group by 1 order by 3 desc,1""").fetchall()
    check(peaks[0]==(DAYS[2],527,523,20) and peaks[1][2]==43 and sum(x[1] for x in peaks)==11890,'peak')
    csvfile(td/'主期限异常日.csv',[['行情日','初次超限','原价仍超限','其中前20']]+peaks)
    for m,v in [(STOCK,'s'),(ACTIONS,'events')]:
        db.read_parquet([bind(Path(k),h,pins) for k,h in read(m)['files'].items() if m!=STOCK or 'year=2021/' in k],
            hive_partitioning=False).create_view(v)
    db.read_parquet(bind(K/'raw.parquet',read(K/'raw.json')['sha256'],pins)).create_view('r')
    data=q("""select s.ticker,s.date,ordinal,s.open,s.high,s.low,s.close,s.volume,flags,s.closeunadj,
        exists(select 1 from events e where s.ticker=e.ticker and e.date>='2021-04-08' and e.action='split') action_seen
        from s join r using(ticker,date) where s.date between '2021-04-08' and '2021-04-14' order by 1,2""").fetchall()
    check(len(data)==len({r[:2] for r in data}) and sorted({r[1] for r in data})==DAYS,'daily keys')
    sources=read(K/'规则与范围.json')['sources']['raw']
    rows=[]
    for t,b in groupby(data,lambda r:r[0]):
        p=RAW.parent/'raw'/(t+'.csv')
        files=Path(bind(p,sources[t]['sha256'],pins)).read_bytes().splitlines()
        batch=list(b)
        matches={};lookup=set(DAYS)
        for line in files:
            mm,dd,yy=line.partition(b',')[0].decode().split('/')
            k=yy+'-'+mm.zfill(2)+'-'+dd.zfill(2)
            if k in lookup:
                check(k not in matches,'date collision')
                matches[k]=line
        for _,day,i,o,h,l,c,v,f,u,split in batch:
            if split or f&15 or R(c)!=R(u) or R(v)<=0:
                rows.append([t,day,'有拆合股' if split else '原价或成交量待核']+[None]*6)
                continue
            check(matches[day]==files[i-1],'raw day')
            x=list(map(R,[o,h,l,c]))
            z=extract(files,i,day)
            flags=mask(x,z)
            alt=list(map(D,matches[day].decode().split(',')[1:5]))
            bits=sum(bit for bit,a,b in zip((1,2,4,8),map(D,[o,h,l,c]),alt) if a*100>b*101 or a*100<b*99)
            check(bits==flags and min(z)>0,'decimal cross-check')
            rows.append([t,day,'同日对照',bits,x[0]>z[1] or x[0]<z[2],z[0]>x[1] or z[0]<x[2],
                         x[1]>=z[1] and x[2]<=z[2],x[1]<=z[1] and x[2]>=z[2],int(x[0]>z[0]) if bits&1 else None])
    csvfile(td/'同日逐项.csv',[['ticker','dt','state','bits','primary_out','ref_out','primary_contains','ref_contains','primary_higher']]+rows)
    db.read_csv(str(td/'同日逐项.csv'),sample_size=-1).create_view('comparison')
    q("""create temp view cases as select *,count(bits) over(partition by ticker)=5 same_five from comparison""")
    summary=q("""select dt::varchar,count(*),countif(state='有拆合股'),countif(state='原价或成交量待核'),count(bits),countif(bits%2=1),
        countif(same_five),countif(same_five and bits%2=1),countif(same_five and bits&2=2),countif(same_five and bits&4=4),
        countif(same_five and bits&8=8),countif(same_five and primary_out),countif(same_five and ref_out),
        countif(same_five and primary_contains and not ref_contains),countif(same_five and ref_contains and not primary_contains)
        from cases group by 1 order by 1""").fetchall()
    roster=set.intersection(*[{r[0] for r in rows if r[1]==d and r[3] is not None} for d in DAYS])
    for d,n,s,w,good,bad,fixed,fo,*rest in summary:
        check(n==s+w+good and fixed==len(roster) and fo==sum(r[3]%2 for r in rows if r[1]==d and r[0] in roster),'control set')
    cols='日期 匹配代码 有拆合股 另待核 当日可对照 当日开盘超限 固定组数 固定组开盘超限 固定组最高超限 固定组最低超限 固定组收盘超限 主开盘超参考范围 参考开盘超主范围 主范围严格包含参考 参考范围严格包含主'.split()
    csvfile(td/'同组五日.csv',[cols]+summary)
    ties=q("""select 榜单,信号日::varchar,端点,count(*),countif(same_five),countif(bits%2=1),countif(bits is null)
         from prior left join cases on 行情日=dt and 目录代码=ticker where 行情日='2021-04-12'
         group by all order by 1,2""").fetchall()
    check(sum(r[3] for r in ties)==28 and sum(r[5]+r[6] for r in ties)==28,'affected seats')
    csvfile(td/'关联信号.csv',['榜单 信号日 端点 关联席位 其中固定组 原价超限 另待核'.split()]+ties)
    touched=q("""select count(*),countif(c.same_five),countif(c.bits%2=1),
        countif(c.bits is not null and c.bits<>a.raw_residual),countif(c.bits is null) from signals k
        join a using(sid,dt) left join cases c using(ticker,dt) where k.dt='2021-04-12'""").fetchall()[0]
    check(touched[0]==527 and touched[3]==0,'matched daily keys')
    return dict(pins=pins,code=sha(CODE),files={p.name:sha(p) for p in td.iterdir()},days=[list(r) for r in summary],columns=cols,
       overlap=list(touched),signals=[list(r) for r in ties],peak=list(peaks[0]),runner_up=list(peaks[1]),
       scope='按短线1日原价分歧数定位异常日期。对照固定五日共同代码，无当日或后续拆合股。不将代码对照当作身份、独立裁决或成交证据。含拆合股等项目另列，历史样本不变。不得按当日异常替换价格、认定哪家有错或据此删样本。',
       returns_read=False,labels_released=0,formal=False,applied=0)
if __name__=='__main__':
    guard(DEST,4<<30)
    with external_output_lock(M/'V3.2.lock'),connect() as db,TemporaryDirectory(dir=SAVE) as tmp:
        td=Path(tmp)
        proof=run(db,td)
        write(td/AUDIT.name,proof)
        if not DEST.exists():td.rename(DEST)
        check(read(AUDIT)==proof and all(sha(DEST/k)==h for k,h in proof['files'].items()),'readback')
        record('04',AUDIT)
        print(AUDIT,sha(AUDIT),proof['days'],proof['overlap'],proof['signals'])

