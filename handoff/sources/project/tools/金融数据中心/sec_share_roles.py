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
from sec_class_prices import REPORT as PRICE,I,FIX,LED,CAL,gzip,csv,STOCKS
from sec_class_ledger import ROOT,inputs
DEST=OUT/'代码与实际交易边界'
REPORT=DEST/'普通股及终止单位核证.json'
POLICY=dict(BASE,目标='将普通股、未拆单位和终止日别名分离，确认旧筛选和预热价格差异。',
 范围='前批六段冲突及四个别名，另反查相同终止事件的全池暴露。区间左闭右开。',
 输入='SEC申报实际交易说明、季度清单、D002、D003、D007、交易日历与试算证据。',
 判断规则='各用申报原文、同主体另一证券、季度及事件对证。冲突日单列并排查整行缺失。供应商后缀不当作新普通股。预测时点另验。',
 业务边界='事后事实与当时可知分列，不回填真实到达时间。未见当日独立成交凭证不改报价，不反推首笔成交，不直接放行。',
 独立验收='逐日与复验用途双向对账，另由原始行动、申报及观察窗口复查。保留反例和未决。',输出='申报定位、窗口风险、日期差集、终止日与剩余同类事件。')
# 文件日、实际开始交易日、原文证据（含组合单位与普通股的区别）。
START={
 'GPAC':('2021-03-11','2021-03-04','Class A common stock and warrants commenced public trading','GPACW'),
 'HCII':('2022-03-31','2021-03-18','our Class A common stock and warrants became available for separate trading','HCIIW'),
 'AURC':('2022-03-25','2021-05-03','public shares and public warrants commenced separate public trading','AURCW'),
 'MAQC':('2022-03-25','2021-06-07','public shares and public warrants commenced separate public trading','MAQCW'),
 'OAKU':('2023-05-19','2023-05-19','and began trading today on NASDAQ','OAKUW'),
 'QETA':('2024-03-25','2023-11-30','common stock and rights comprising the units began separate trading','QETAR')}
END={
 'AMCIU':('2021-02-09','2021-02-05','public units automatically separated','ADN'),
 'BLUWU':('2021-09-15','2021-09-10','Blue Water u nits automatically separated','CRXT'),
 'TVACU':('2022-02-14','2022-02-11','each Thayer Unit was separated','ISPO'),
 'TDACU':('2021-11-04','2021-11-01','outstanding units separated','LTRY')}
def sources(db,pins,items):
    for f,h,tables in items:
        check(sha(f)==h and read(f)['snapshot']==V,'绑定')
        pins[str(f)]=h
        for k,t in tables:
            p=f.parent/(k+'.parquet');pins[str(p)]=read(f)['files'][p.name]
            check(sha(p)==pins[str(p)],'证据 '+k);db.read_parquet(str(p)).create_view(t)
def init(db):
    pins=inputs(db)
    sources(db,pins,[(PRICE,'d36d0fbb2fc84f40d98bea9fb391210d7ac6b865088904276f8dcf0ba256eba2',[('复验并集','priorq'),('尾部依赖','edge')]),
      (I,'25be3236b5a23a990192cf7c2af75421a1e06e38de31ecafde8cb684a29962a1',[('全部原始用途','a')]),
      (FIX,'8f57a6a4181e21d14ee16c73e2c9f4d64495fe6712f1a112c24724ac83a9c4aa',[('股类冲突','dis'),('范围规则','r')]),
      (LED,'71d005b42d440d7edd2a646fd6995dfa25c624559058097ec86b6f35c53a0e92',[('季度回核','rq'),('末段','tail')])])
    previous=read(LED)
    for p in (CAL,STOCKS):
        pins[str(p)]=sha(p);check(pins[str(p)]==previous['source'][str(p)],'数据源')
    with gzip.open(CAL,'rt') as f:days=[a['session_date'] for a in csv.DictReader(f)]
    check(days==sorted(set(days)),'日历')
    q=db.execute
    q("""create temp table sessions as select dt,lag(dt) over(order by dt) prev,lead(dt) over(order by dt) nxt,
       max(dt) over(partition by left(dt,7))=dt month_end from (select unnest(?) dt)""",[days])
    anchors=q("""select id,company,sym0,lo,hi,ticker from r where rule0='SHARE_CONFLICT'
       union all select distinct r.id,r.company,r.sym0,r.lo,r.hi,r.ticker from tail t join r on t.id=r.id and t.sym0=r.sym0 and t.asof_day=r.hi order by 1""").fetchall()
    check(len(anchors)==10 and {v[2] for v in anchors}==START.keys()|END.keys(),'目标')
    q("""create temp table cite(id int,company varchar,sym0 varchar,lo varchar,hi varchar,ticker varchar,
       role0 varchar,filed varchar,accepted varchar,stated varchar,peer varchar,path0 varchar,position0 int,passage varchar)""")
    for i,c,s,l,h,t in anchors:
        opening=s in START
        d,when,key,peer=(START|END)[s]
        item,=[v for v in previous['proof'] if v['filed']==d and v['path'].startswith(str(int(c))+'/') and v['form']==('10-K' if opening and s!='OAKU' else '8-K')]
        p=ROOT/item['path'];pins[str(p)]=sha(p)
        check(pins[str(p)]==previous['source'][str(p)],'SEC原件')
        x=clean(p.read_text()).replace(' ,',',')
        fmt=lambda w:datetime.fromisoformat(w).strftime('%B %-d, %Y')
        left=1350 if s=='OAKU' else 270
        matches=[m.start() for m in re.finditer(re.escape(key),x,re.I) if fmt(when) in x[max(0,m.start()-left):m.end()+170] and peer in x[max(0,m.start()-410):m.end()+260]]
        check(bool(matches) and (opening or fmt(h) in x),'核对日期及证券 '+s)
        pos=matches[0];excerpt=x[max(0,pos-max(left,410)):pos+len(key)+260]
        check(not opening or re.search(r'\b'+s+r'\b',excerpt),'普通股 '+s)
        q('insert into cite values (?,?,?,?,?,?,?,?,?,?,?,?,?,?)',[i,c,s,l,h,t,'SHARE' if opening else 'END',d,item['accepted'],when,s+'U' if opening else peer,item['path'],pos,excerpt])
    parts=[k for k in read(STOCKS)['files'] if re.search(r'year=(2021|2022|2023)/',k)]
    check({re.search(r'year=(\d+)/',k)[1] for k in parts}=={'2021','2022','2023'},'分区')
    for k in parts:
        pins[k]=sha(Path(k));check(pins[k]==read(STOCKS)['files'][k],'行情')
    db.read_parquet(sorted(parts),hive_partitioning=False).create_view('bars0')
    return pins
def assess(db):
    q=db.execute
    facts=lambda sql:[list(r) for r in q(sql).fetchall()]
    q("""create temp table paired as with stats0 as (select id,sym0,lo,hi,count(distinct quarter_end) num_q
        from rq where accepted_hint and kind='SHARE_HINT' group by all)
        select c.*,p.permaticker alt,p.ticker other_code,i.lo peer_start,coalesce(k.num_q,0) num_q,
        if(c.role0='SHARE',c.lo,c.hi) event_dt,if(c.role0='SHARE',c.lo,i.lo)=c.stated aligned,false eligible
        from cite c join master p on c.company=p.cik and p.permaticker<>c.id and p.price_role='stocks'
        join intervals i on p.permaticker=i.id and i.sym=c.peer and i.lo between if(c.role0='SHARE',c.lo,c.hi) and
          (if(c.role0='SHARE',c.lo,c.hi)::date+5)::varchar
        left join stats0 k on (c.id,c.sym0,c.lo,c.hi)=(k.id,k.sym0,k.lo,k.hi)
        where c.role0='END' or (exists(select 1 from acts a where a.action='spacunitseparation' and a.date=c.lo and a.ticker=c.ticker and a.contraticker=c.peer)
          and exists(select 1 from intervals b where c.id=b.id and b.sym=c.peer and b.hi=c.lo))""")
    check(facts("select count(*),count(distinct id),countif(role0='SHARE' and num_q>0),countif(aligned) from paired")==[[10,10,6,5]],'股类与边界')
    q("""create temp table differences as select b.id,b.sym0,b.role0,b.stated,b.event_dt,b.peer_start,b.alt,
       s.dt,s.prev,s.nxt,s.month_end,if(s.dt<b.event_dt,'EARLIER_THAN_VENDOR',if(b.role0='END','SUCCESSOR_CODE','BEFORE_SEPARATION')) reason,
       i.sym historical_symbol,j.sym peer_symbol,u.volume raw_volume,v.volume peer_volume,
       exists(select * from panel p where p.id=b.id and p.asof_day=s.dt) original,
       exists(select * from panel p where p.id=b.alt and p.asof_day=s.dt) peer_present,false eligible
       from paired b join sessions s on s.dt>=least(stated,if(role0='END',peer_start,event_dt)) and s.dt<greatest(stated,if(role0='END',peer_start,event_dt))
       left join intervals i on i.id=b.id and s.dt>=i.lo and s.dt<i.hi left join intervals j on j.id=b.alt and s.dt>=j.lo and s.dt<j.hi
       left join bars0 u on u.ticker=b.ticker and u.date=s.dt left join bars0 v on v.ticker=b.other_code and v.date=s.dt""")
    q("""create temp table aliases as select f.date dt,f.ticker,f.contraticker old_sym,t.contraticker new_sym,m.permaticker id,
       m.cik,m.hi,m.categories,coalesce(t.contraticker=f.contraticker||regexp_extract(t.contraticker,'[0-9]+$'),false) added_suffix,
       ends_with(f.contraticker,'U') u_hint,count(p.d) obs,countif(p.monthly) monthly,b.id is not null verified_event,false eligible
       from acts f join acts t using(ticker,date) join acts d using(ticker,date)
       left join master m on m.ticker=f.ticker and m.price_role='stocks' and f.date between m.lo and m.hi
       left join panel p on p.id=m.permaticker and p.asof_day=f.date left join paired b on b.id=m.permaticker and b.role0='END' and b.event_dt=f.date and b.sym0=f.contraticker
       where f.action='tickerchangefrom' and t.action='tickerchangeto' and d.action='delisted' and regexp_matches(t.contraticker,'[0-9]+$')
       and f.date between '2015-01-01' and '2025-12-31' group by all""")
    check(facts("select count(distinct ticker),countif(verified_event),sum(obs) filter(verified_event) from aliases")==[[677,4,5]],'同类事件')
    q("""create temp table review0 as select a.id,a.d,a.asof_day,a.purpose,a.old_state,a.lag_day,a.cutoff_utc,
       b.sym0,b.stated,b.lo,b.accepted,a.old_state in ('VALID','FINITE') had_value,
       case when a.asof_day<b.stated then 'BEFORE_STATED'
            when a.purpose='ROC10' and a.lag_day<least(b.stated,b.lo) then 'UNIT_LAG'
            when a.purpose='ROC10' and a.lag_day<greatest(b.stated,b.lo) then 'LAG_DATE_CONFLICT'
            when a.purpose='MOM12_1' and exists(select * from sessions s where s.month_end and s.dt>=date_trunc('month',a.d::date-interval 12 month)::date::varchar
                 and s.dt<left(a.d,7)||'-01' and s.dt<greatest(b.stated,b.lo)) then 'MONTHLY_LOOKBACK'
            when a.purpose='NATR14' and a.seed_date<greatest(b.stated,b.lo) then 'CHECK_SEED'
            else 'SHARE_SUPPORTED' end decision,
       q0.stage0 prior_stage,false eligible
       from dis d join a using(id,d,asof_day,purpose,cutoff_utc) join paired b using(id)
       left join priorq q0 on (q0.id,q0.d,q0.purpose)=(a.id,a.d,a.purpose)""")
    check(facts('select count(*),count(distinct(id,d,purpose)),countif(eligible) from review0')==[[8034,8034,0]],'复核覆盖')
    q("""create temp table flags as select id,d,asof_day,purpose,decision issue from review0 where decision<>'SHARE_SUPPORTED'
       union all select id,d,asof_day,purpose,'TERMINAL_UNIT' from edge""")
    q("""create temp table addq as select f.*,p.input_mask,w.stage0 from flags f join panel a using(id,d,asof_day)
       cross join lateral (select if(f.purpose in ('ROC10','MOM12_1'),a.a_change,a.b_change) input_mask) p
       left join priorq w using(id,d,asof_day,purpose) where a.monthly=(f.purpose in ('MOM12_1','GP_AT'))""")
    q("""create temp table queue_final as select * from priorq union all
       select id,d,asof_day,purpose,input_mask,issue,'SHARE_EDGE' from addq where stage0 is null""")
    check(facts("select count(*),count(distinct (id,d,purpose)) from queue_final")[0]==[214587+q("select count(*) from addq where stage0 is null").fetchall()[0][0]]*2
        and facts("select count(*) from flags")==facts("select count(*) from addq"),'队列对账')
    return dict(boundaries=facts("select sym0,stated,event_dt,peer_start,num_q from paired order by 1"),
      dates=facts("select sym0,reason,count(*),countif(original),count(raw_volume),count(peer_volume) from differences group by all order by 1"),
      aliases=facts("select u_hint,verified_event,count(*),countif(obs>0),sum(obs) from aliases group by all order by 1,2"),
      causes=facts("select decision,count(*),countif(had_value) from review0 group by 1 order by 1"),
      queue=facts("select issue,count(*),countif(stage0 is null) from addq group by 1 order by 1"),total=facts("select count(*) from queue_final")[0][0])
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('股类交接','paired','id'),('日期差集','differences','id,dt'),('同类末日','aliases','ticker,dt,id'),('逐用途复查','review0','id,d,purpose'),('关注原因','addq','id,d,purpose'),('复验并集','queue_final','id,d,purpose')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
