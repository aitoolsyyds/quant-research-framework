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
from sec_share_roles import REPORT as EDGE,sources,PRICE,CAL,STOCKS,ROOT,I,LED,gzip,csv
from sec_class_prices import SRC,MASTER
DEST=OUT/'普通股预热和缺口'
REPORT=DEST/'六段逐端点及应有观察复验.json'
POLICY=dict(BASE,目标='从旧试算实际行情行号反向核对普通股前身、未拆单位及日期冲突，分离已引用和无数值。',
 范围='六个普通股区间及四个退市别名关联的全部原用途。重建可供核实的潜在缺失观察，不把申报日期视为必有成交。',
 输入='原始行情、试算值和输入位置、当前行情、交易日历、逐段文件证据及日期差集。',
 判断规则='从窗口实际使用的旧输入位置反查前身价格，核对新旧快照、交易日和历史范围。种子缺失与无财报的行不作有值。只判断历史输入可疑性。',
 输出='实有值端点、受影响用途、财报空值证据、应有范围调查键与边界反例。',
 业务边界='分开成交可能性、事后申报与当时可用性。不推算策略或信号，不在历史资格层直接插入缺口。',
 独立验收='从原始位置、原证券号、日历分别重建，与前序仅靠窗口的判断求双向差。')
def init(db):
    pins={}
    sources(db,pins,[(EDGE,'aab0aef8152f9011f91b88eac9c9f4db910f68d429ab0e06955dac2c80d0fc75',[('股类交接','bnd'),('日期差集','gap'),('逐用途复查','use0'),('复验并集','queue0')]),
      (PRICE,'d36d0fbb2fc84f40d98bea9fb391210d7ac6b865088904276f8dcf0ba256eba2',[('尾部依赖','edge')]),
      (I,'25be3236b5a23a990192cf7c2af75421a1e06e38de31ecafde8cb684a29962a1',[])])
    parent=read(PRICE)['source'];prev=read(I)['source']
    def bind(p):
        h=parent.get(str(p),prev.get(str(p),read(STOCKS)['files'].get(str(p))))
        check(h and sha(p)==h,'来源 '+p.name);pins[str(p)]=h
    for p in [CAL,STOCKS,MASTER,SRC/'范围.json']:bind(p)
    db.read_parquet(str(MASTER)).create_view('md')
    for lane in ('price188','month56','price77','fiscal'):
        paths=[]
        for item in read(SRC/'范围.json')['files'].values():
            if item['lane']!=lane:continue
            p=Path(item['output']['path']);bind(p);paths.append(str(p))
        check(len(paths)==len(set(paths))==132,'旧批次');db.read_parquet(paths,hive_partitioning=False).create_view(lane)
    index=O.parent/'因子历史库/规划与交接/2015-2025/公共输入候选索引.json';bind(index)
    manifest=Path(read(index)['price']['path']);bind(manifest)
    src=read(manifest);p=Path(src['source']['path']);bind(p)
    paths=[r['path'] for r in src['partitions']]
    for k in paths:bind(Path(k))
    db.read_parquet(paths,hive_partitioning=False).create_view('trial')
    years={r[0] for r in db.execute("""select distinct left(dt,4) from (
       select d dt from use0 union all select lag_day from use0 union all select d from edge union all select lag_day from edge)
       where dt is not null""").fetchall()}
    years|={str(int(y)-1) for y in years}
    paths=[k for k in read(STOCKS)['files'] if any('/year='+y+'/' in k for y in years)]
    check(all(any('/year='+y+'/' in k for k in paths) for y in years),'输入年份')
    for k in paths:bind(Path(k))
    db.read_parquet(paths,hive_partitioning=False).create_view('current0')
    q=db.execute
    q("""create temp table raw0 as select file_row_number pos,ticker,date,close,closeadj
        from read_parquet(?,file_row_number=true) where ticker in (select distinct ticker from trial
        where permaticker in (select id from bnd))""",[str(p)])
    with gzip.open(CAL,'rt') as f:ds=[a['session_date'] for a in csv.DictReader(f)]
    ends=list({dt[:7]:dt for dt in ds}.values())
    q('create temp table mm as select unnest(?) dt,unnest(?) seq',[ends[12:],[ends[j-12:j] for j in range(12,len(ends))]])
    q('create temp table dd as select unnest(?) dt,unnest(?) prior',[ds[10:],ds[:-10]])
    return pins
def assess(db):
    q=db.execute
    facts=lambda sql:[list(r) for r in q(sql).fetchall()]
    q("""create temp table full0 as select id,d,asof_day,purpose,old_state,lag_day,cutoff_utc,decision from use0
       union all select id,d,asof_day,purpose,old_state,lag_day,cutoff_utc,'END' from edge""")
    q("""create temp table check0 as with f as (select *, 'SHARADAR:'||id sid from full0)
       select f.*,t.modeled_ratio is not null actual,t.reason, t.numerical_state oldflag from f join fiscal t on
       (t.security_id,t.observation_date,t.cutoff_utc)=(sid,d,f.cutoff_utc) where purpose='GP_AT'
       union all select f.*,t.modeled_natr_pct is not null,t.first_missing_day::varchar,t.numerical_status from f join price77 t on
       (t.security_id,t.observation_date,t.cutoff_utc)=(sid,d,f.cutoff_utc) where purpose='NATR14'
       union all select f.*,t.modeled_return is not null,null,t.numerical_status from f join month56 t on
       (t.security_id,t.observation_date,t.cutoff_utc)=(sid,d,f.cutoff_utc) where purpose='MOM12_1'
       union all select f.*,t.modeled_roc_pct is not null,null,t.numerical_status from f join price188 t on
       (t.security_id,t.observation_date,t.cutoff_utc,t.lag_day)=(sid,d,f.cutoff_utc,f.lag_day) where purpose='ROC10'""")
    check(facts("select count(*),count(distinct(id,d,purpose)),countif(actual<>(old_state in ('FINITE','VALID'))) from check0")==[[8044,8044,0]],'旧试算')
    q("""create temp table point0 as with z as (
       select f.id,f.d,f.purpose,f.decision,unnest([p.lag_day,f.d]) dt,unnest([p.lag_source_row_id,p.current_source_row_id]) pos,
       unnest([p.lag_close,p.current_close]) px from check0 f join price188 p on (p.security_id,p.observation_date,p.cutoff_utc)=(sid,d,f.cutoff_utc)
       join dd on dd.dt=f.d and dd.prior=p.lag_day where f.actual and purpose='ROC10'
       union all select f.id,f.d,f.purpose,f.decision,unnest(mm.seq),unnest(t.source_row_ids),unnest(t.closeadj) from check0 f
       join month56 t on (t.security_id,t.observation_date,t.cutoff_utc)=(sid,d,f.cutoff_utc) join mm on mm.dt=f.d
       where f.actual and purpose='MOM12_1' and len(t.source_row_ids)=12 and len(t.closeadj)=12)
       select z.*,b.sym0,b.role0,t.ticker trial_code,m.ticker current_code,o.ticker orig_code,o.date orig_date,t.source_row_id,
       if(z.purpose='ROC10',t.close,t.closeadj) bucket_px,if(z.purpose='ROC10',o.close,o.closeadj)::double archive_px,
       if(z.purpose='ROC10',v.close,v.closeadj)::double current_px,
       case when b.role0='END' then 'ENDING_UNIT' when z.dt<least(b.lo,b.stated) then 'UNIT_PERIOD'
         when z.dt<greatest(b.lo,b.stated) then 'DATE_CONFLICT' else 'SHARE_PERIOD' end phase,false eligible
       from z join bnd b using(id) join md m on m.permaticker=z.id and m.price_role='stocks'
       left join raw0 o on o.pos=z.pos left join trial t on t.permaticker=z.id and t.date=z.dt::date
       left join current0 v on v.ticker=m.ticker and v.date=z.dt""")
    check(facts("""select count(*)=count(distinct (id,d,purpose,dt)),countif(pos is null or source_row_id is distinct from pos or
       archive_px is distinct from px or px is distinct from bucket_px or orig_code is distinct from trial_code or orig_date is distinct from dt)
       from point0""")==[[True,0]],'引用')
    check({y[0] for y in q('select distinct left(dt,4) from point0').fetchall()}<=
        {y[0] for y in q('select distinct left(date,4) from current0').fetchall()},'实际引用年份')
    q("""create temp table result0 as with agg as (
       select id,d,purpose,count(*) endpoints,countif(phase='UNIT_PERIOD') units,countif(phase='DATE_CONFLICT') disputed,
       countif(phase='ENDING_UNIT') terminal0,countif(px is distinct from current_px) revised from point0 group by all)
       select f.*,a.endpoints,a.units,a.disputed,a.terminal0,a.revised,q0.stage0,
       case when not actual then 'NO_VALUE' when a.terminal0>0 then 'ENDING_UNIT' when a.units>0 then 'UNIT_USED'
        when a.disputed>0 then 'DATE_RISK' when f.purpose='GP_AT' then 'FISCAL_ONLY' else 'UNFLAGGED' end outcome,false eligible
       from check0 f left join agg a using(id,d,purpose) left join queue0 q0 using(id,d,purpose,asof_day)""")
    check(facts("""select count(*),countif(coalesce(endpoints,0)<>if(actual,case purpose when 'ROC10' then 2 when 'MOM12_1' then 12 else 0 end,0)),
       countif((outcome in ('UNIT_USED','DATE_RISK','ENDING_UNIT') or decision='END') and stage0 is null) from result0""")==[[8044,0,0]],'漏报')
    q("""create temp table absent0 as select id,sym0,prev d,dt asof_day,false monthly,historical_symbol,raw_volume,false eligible from gap where reason='EARLIER_THAN_VENDOR'
       union all select id,sym0,dt,dt,true,historical_symbol,raw_volume,false from gap where reason='EARLIER_THAN_VENDOR' and month_end""")
    check(facts("""select count(*),countif(monthly),countif(eligible) from absent0""")==[[11,1,0]],'应有调查')
    return dict(uses=facts("select purpose,outcome,count(*),sum(endpoints),sum(revised) from result0 group by all order by 1,2"),
      date_risk=facts("select sym0,phase,count(*),count(distinct dt) from point0 where phase<>'SHARE_PERIOD' group by all order by 1,2"),
      compare=facts("select decision,outcome,count(*) from result0 where actual and decision<>'SHARE_SUPPORTED' group by all order by 1,2"),
      missing=facts("select sym0,count(*),countif(monthly) from absent0 group by all order by 1"))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('原始输入','point0','id,d,purpose,dt'),('复验结果','result0','id,d,purpose'),('调查缺口','absent0','id,d,monthly')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
