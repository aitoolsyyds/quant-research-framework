from issuer_spells_audit import (REPORT as AUD,M,O,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,save_new,connect,VERSION,
    TemporaryDirectory,persist,POLICY as BASE)
from issuer_spells_clock import PACKAGE,RECEIPT
from research_gp_exposure import F,ROLES
from zipfile import ZipFile
from decimal import Decimal
from review_amounts import clean,rows
from datetime import datetime
import json,re
SCRIPT=Path(__file__)
OUT=WORK/'V2.2研究输入范围'/sha(SCRIPT)[:16]
from research_separation_filings import REPORT as FIL,EV,CAL,WIN,csv,gzip,sources
from research_class_roc import SRC,LEDGER,BRANCH
from collections import defaultdict
DEST=OUT/'拆分涉及的实际试算输入'
REPORT=DEST/'三用途原始位置及证据覆盖.json'
POLICY=dict(BASE,目标='把旧值涉及的报价压缩到不同证券和交易日，核验实际引用与资格未知的时间关系，区分已确认的拆分时点与尚无证明的供应商节点。',
 范围='全部21080个有旧值的交集，动量12位置，ROC两个端点，递推按原种子至最后受影响观察日逐交易日查原文件。',
 输入='旧批次的日期、位置和值，独立日历、原始价格与分桶、拆分事件、已核实原件、独立Kibot未调整价格与行号。',
 判断规则='按原交易日核对组合单位前段、普通股主档区间、更晚的代码及上市前。对原始行情做未调整收盘比较，保留双价、单价、缺口、历史冲突。递推按区间索引定位，不重复展开相同前缀。',
 容差='交易日期、原始行号和旧价格精确一致，独立未调整收盘按十进制比较，成交量口径单列。',
 业务边界='旧时钟只用于定位，分离后不自动延用单位。递推仅复核所需输入序列，不计算ATR和指标，不重写历史资格或主档。后续代码不可沿用原代码查行情。',
 输出='实际引用、种子交易日、原文件及独立日线逐键、风险分组与缺口。保留原先无值依赖。',
 独立验收='全范围原价格逐点核对，原始ZIP同源性、跨时段、后续更名和独立行情对照分开记录。')
def init(db):
    pins={};q=db.execute
    sources(db,pins,[(EV,'f17dec79f0b26965639285173b9cdf1cdfe835ea18a0e29d4c5ea113cae7befd',
      [('用途全键','mapped'),('全期拆分','events0'),('递推','rec0'),('价格点','direct0')]),
      (FIL,'e6945400d48df08c34d364d574160b4f6e3b5bdaa307ce8fe4ac5f39f2f2a4d3',[('双时间','clocks')]),
      (WIN,'a777699527390bcd6e244a7f4d8289f525fd5329f9a7bad257a385d42a5d50f6',[])])
    ref=read(WIN)['source']
    def pin(p,h=None):
        pins[str(p)]=sha(p);check(pins[str(p)]==(h or ref[str(p)]),p.name);return p
    with gzip.open(pin(CAL),'rt') as f:days=[x['session_date'] for x in csv.DictReader(f)]
    q("""create temp table sessions as select dt,row_number() over(order by dt) daynum,
      max(dt) over(partition by left(dt,7))=dt monthend from (select unnest(?) dt)""",[days])
    files=read(pin(SRC/'范围.json'))['files'].values()
    for lane in ['price188','month56','price77']:
        paths=[str(pin(Path(x['output']['path']))) for x in files if x['lane']==lane]
        db.read_parquet(paths,hive_partitioning=False).create_view(lane)
    index=pin(O.parent/'因子历史库/规划与交接/2015-2025/公共输入候选索引.json')
    info=read(pin(Path(read(index)['price']['path'])))
    origin=pin(Path(info['source']['path']))
    db.read_parquet([str(pin(Path(z['path']))) for z in info['partitions']],hive_partitioning=False).create_view('buckets')
    q("create temp table used as select * from mapped where valued")
    q("""create temp table refs as with roc as (
       select u.id,u.d,u.purpose,u.event_line,unnest([p.lag_day,p.observation_date]) dt,unnest([p.lag_close,p.current_close]) val0,
        unnest([p.lag_source_row_id,p.current_source_row_id]) pos,unnest([1,2]) slot0
        from used u join price188 p on p.security_id='SHARADAR:'||u.id and p.observation_date=u.d
         where u.purpose='ROC10' and p.modeled_roc_pct is not null),
      months as (select dt,list(dt) over(order by dt rows between 12 preceding and 1 preceding) dates0 from sessions where monthend),
      mom as (select u.id,u.d,u.purpose,u.event_line,unnest(m.dates0) dt,unnest(p.closeadj) val0,
           unnest(p.source_row_ids) pos,generate_subscripts(p.closeadj,1) slot0
        from used u join month56 p on p.security_id='SHARADAR:'||u.id and p.observation_date=u.d join months m on m.dt=u.d
         where u.purpose='MOM12_1' and p.modeled_return is not null)
      from roc union all from mom""")
    q("""create temp table rolling as select u.id,u.d,u.event_line,p.seed_date seed0,p.close val0,b.daynum-a.daynum+1 sessions0,
       p.first_missing_day,p.prefix_sessions
       from used u join price77 p on p.security_id='SHARADAR:'||u.id and p.observation_date=u.d
       join sessions a on a.dt=p.seed_date join sessions b on b.dt=u.d
       where u.purpose='NATR14' and p.modeled_natr_pct is not null""")
    q("""create temp table prefixes as with spans as (
       select id,event_line,seed0,max(d) last0 from rolling group by all)
       select id,event_line,seed0,dt,daynum-row_number() over(partition by id,event_line,seed0 order by dt) off0,
         row_number() over(partition by id,event_line,seed0 order by dt) seq0 from spans join sessions on dt between seed0 and last0""")
    q("""create temp table want as select distinct id,event_line,dt from refs union select id,event_line,dt from prefixes""")
    q("""create temp table price0 as select w.*,p.ticker,p.source_row_id pos,p.close,p.high,p.low,p.closeunadj raw0,p.closeadj,p.volume
        from want w left join buckets p on p.permaticker=w.id and p.date=w.dt::date""")
    q("""create temp table orig as select file_row_number pos,ticker,date::varchar dt,high::double high,low::double low,close::double close,
        closeunadj::double raw0,closeadj::double closeadj,volume::double volume
        from read_parquet(?,file_row_number=true) semi join price0 p on file_row_number=p.pos""",[str(origin)])
    q("""create temp table scope as select p.*,e.unit0,e.share0,e.start0,e.lo,e.hi,e.ticker as present_name,e.names0,e.early_change,
       c.stated,c.confirmed_at,c.historical,
       case when p.dt<e.lo then 'PRIOR' when p.dt>=e.hi then 'SUCCESSOR' when p.dt<e.start0 then 'UNIT_PERIOD' else 'SHARE_PERIOD' end period0,
       case when c.confirmed_at is not null and p.dt<c.stated then 'BEFORE_SEPARATE'
         when c.confirmed_at is not null and p.dt<e.start0 then 'COEXISTENCE' when c.confirmed_at is not null and p.dt<e.hi then 'AFTER_SWITCH'
         else 'UNVERIFIED' end market0
       from price0 p join events0 e using(event_line) left join clocks c using(event_line)""")
    want=defaultdict(set)
    for s,d in q("""select unnest([unit0,share0]),dt from scope
        where period0 in ('UNIT_PERIOD','SHARE_PERIOD') and not early_change""").fetchall():want[s].add(d)
    pin(LEDGER,'06ee711db31fe0a994f56f97667ec43d742f1f45dbbcc95875a9566c0ce86f2a')
    with LEDGER.open() as f:known={x['symbol']:x for x in map(json.loads,f) if x['symbol'] in want and x['adjustment_mode']=='raw'}
    rec=[]
    for s,dates in sorted(want.items()):
        p=BRANCH/'raw/kibot/raw'/(s+'.csv');data={}
        if s in known:
            x=known[s];check(p.resolve()==Path(x['path']).resolve() and x['status']=='downloaded','日线')
            pin(p,x['sha256'])
            with p.open() as f:
                for n,r in enumerate(csv.reader(f),1):
                    mo,dy,yr=r[0].split('/');dt=yr+'-'+mo+'-'+dy
                    if dt not in dates:continue
                    check(dt not in data,'独立键')
                    data[dt]=(n,r[4],r[5])
        else:check(not p.exists(),'未登记')
        rec.extend((s,d,s in known,*data.get(d,(None,None,None))) for d in dates)
    q("""create temp table evidence as select unnest(?) sym,unnest(?) dt,unnest(?) available,unnest(?) line0,unnest(?) price0,unnest(?) vol0""",
        [list(x) for x in zip(*rec)])
    return pins
def assess(db):
    q=db.execute;facts=lambda sql:[list(x) for x in q(sql).fetchall()]
    check(facts("""select count(*),count(distinct(id,d,slot0,purpose)),count(pos) from refs""")==[[29734]*3],'两端')
    check(facts("""select count(*),countif(prefix_sessions<>sessions0 or first_missing_day is not null),count(distinct id)
        from rolling""")==[[12028,0,9]],'递推日历')
    check(not q("""select 1 from price0 p left join orig o using(pos) where p.pos is null or
        (p.ticker,p.dt,p.close,p.high,p.low,p.raw0,p.closeadj,p.volume) is distinct from (o.ticker,o.dt,o.close,o.high,o.low,o.raw0,o.closeadj,o.volume) limit 1""").fetchall(),'原始位置')
    check(not q("""select 1 from refs r left join price0 p using(id,event_line,dt) where r.pos is distinct from p.pos
        or r.val0 is distinct from if(r.purpose='ROC10',p.close,p.closeadj) limit 1""").fetchall(),'试算端点')
    check(not q("""select 1 from rolling r left join prefixes k on r.id=k.id and r.seed0=k.seed0 and r.d=k.dt
        left join price0 p on p.id=r.id and p.dt=r.d where k.seq0 is distinct from r.sessions0 or p.close is distinct from r.val0 limit 1""").fetchall(),'递推终点')
    q("""create temp table prices as with detail as (
       select x.*,a.line0 u_line,b.line0 s_line,a.price0 u_price,b.price0 s_price,
         x.raw0::decimal(30,12)=a.price0::decimal(30,12) mu,x.raw0::decimal(30,12)=b.price0::decimal(30,12) ms
       from scope x left join evidence a on x.unit0=a.sym and x.dt=a.dt and x.dt>=x.lo and x.dt<x.hi and not x.early_change
       left join evidence b on x.share0=b.sym and x.dt=b.dt and x.dt>=x.lo and x.dt<x.hi and not x.early_change)
       select *,case when early_change then 'IDENTITY_CONFLICT' when period0='SUCCESSOR' then 'SUCCESSOR'
         when period0='PRIOR' then 'PRIOR' when ms and mu then 'SAME' when ms then 'SHARE' when mu then 'UNIT'
         when s_line is null and u_line is null then 'NO_REFERENCE' else 'DIFFERENT' end hint,false eligible from detail""")
    q("""create temp table trace as select r.*,p.period0,p.market0,p.hint,p.u_line is not null and p.s_line is not null dual0,p.volume
        from refs r join prices p using(id,event_line,dt)""")
    q("""create temp table running as select k.*,p.period0,p.market0,p.hint,p.pos,p.volume,p.high,p.low,p.close,
        countif(p.period0='UNIT_PERIOD') over w nu,countif(p.period0='SHARE_PERIOD') over w ns,
        countif(p.period0='SUCCESSOR') over w nx,countif(p.hint='UNIT') over w ku,countif(p.hint='SHARE') over w ks,
        countif(p.volume=0) over w zeros0 from prefixes k join prices p using(id,event_line,dt)
        window w as (partition by k.id,k.event_line,k.seed0 order by seq0 rows unbounded preceding)""")
    q("""create temp table all0 as select id,event_line,purpose,d,count(*) n,countif(period0='UNIT_PERIOD') nu,
        countif(period0='SHARE_PERIOD') ns,countif(period0='SUCCESSOR') nx,countif(hint='UNIT') ku,countif(hint='SHARE') ks,
        countif(volume=0) zeros0,countif(market0='COEXISTENCE') overlap0,countif(hint='IDENTITY_CONFLICT') conflict0
        from trace group by all union all select r.id,r.event_line,'NATR14',r.d,r.sessions0,s.nu,s.ns,s.nx,s.ku,s.ks,s.zeros0,null,null
        from rolling r join running s on r.id=s.id and r.seed0=s.seed0 and r.event_line=s.event_line and r.d=s.dt""")
    q("""create temp table tier as select a.*,e.unit0,e.share0,e.start0,e.early_change,e.names0,e.hi,c.confirmed_at,c.historical,
        case when e.early_change then 'IDENTITY_CONFLICT' when nx>0 then 'LATER_SYMBOL'
             when nu=n then 'UNIT_WINDOW' when nu>0 and ns>0 then 'CROSSES_SWITCH' else 'CHECK' end route0,
        false eligible from all0 a join events0 e using(id,event_line) left join clocks c using(event_line)""")
    check(facts("""select count(*),count(distinct(id,d,purpose)),countif(n<>nu+ns+nx or nu=0) from tier""")==[[21080,21080,0]],'有值')
    check(not q("""select id,d,purpose,event_line from used except all select id,d,purpose,event_line from tier limit 1""").fetchall(),'比较')
    return dict(price=facts('select count(*),count(distinct(id,dt)),countif(volume=0),countif(s_line is not null or u_line is not null) from prices'),
      daily=facts('select count(*),count(distinct id),countif(high is null or low is null or close is null) from running'),
      groups=facts("""select purpose,route0,count(*),countif(ku>0 and ks>0),countif(zeros0>0),countif(overlap0>0)
        from tier group by all order by 1,2"""),clock=facts("select market0,count(*),countif(hint='UNIT'),countif(hint='SHARE') from prices group by 1 order by 1"))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('交易日线依据','evidence','sym,dt'),('原始价格','prices','id,dt,event_line'),('端点','trace','id,d,purpose,slot0'),('递推前缀','running','id,seed0,seq0'),('有值核查','tier','id,d,purpose')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
