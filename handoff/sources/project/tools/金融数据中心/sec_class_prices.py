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
from sec_class_independent import REPORT as I,FIX,LED
from research_unit_windows import REPORT as WINDOW,SRC,CAL,csv,gzip
from research_span import STOCKS,MASTER
DEST=OUT/'股类变更后的价格来源'
REPORT=DEST/'跨期观察逐行核对.json'
POLICY=dict(BASE,目标='把跨段触发的价格依赖核对到原文位置，分清无数值的递推窗口和实有数值的跨类别引用。',
 范围='原108段更正中的所有跨段依赖。实取价格按ROC两个端点与动量十二个月末核查。NATR按旧数值及缺失原因追查。',
 输入='旧价格原行与64分区，试算结果，实际日期与新快照，股类分段、用途资格更正及旧依赖。',
 判断规则='逐日期核对旧位置与旧值、原始行、变动后数值，碰到组合单位价格的后续输出单列。缺种子不作有数值。单独核尾部5个观察。',
 业务边界='只核对输入，不计算任何信号，不据此断言某类价格本身错误。窗口相交不能推定真实收益变化。',
 输出='逐端点定位，实际复验键与类别，跨期追加后的用途复验清单。现行正式库不变。',
 独立验收='按原批次日历和原始行号对照两种窗口，核对缺种子和完整输出，保留新旧差集。')
def prepare(db):
    pins={}
    for f,h,items in [(I,'25be3236b5a23a990192cf7c2af75421a1e06e38de31ecafde8cb684a29962a1',[('跨期复验','e'),('跨期引用','x'),('全部原始用途','a')]),
         (FIX,'8f57a6a4181e21d14ee16c73e2c9f4d64495fe6712f1a112c24724ac83a9c4aa',[('复验并集','oldq'),('范围规则','r')]),
         (LED,'71d005b42d440d7edd2a646fd6995dfa25c624559058097ec86b6f35c53a0e92',[('末段','tail0')])]:
        check(sha(f)==h,'回执')
        pins[str(f)]=h
        for name,t in items:
            p=f.parent/(name+'.parquet')
            check(sha(p)==read(f)['files'][p.name],'范围')
            pins[str(p)]=sha(p);db.read_parquet(str(p)).create_view(t)
    def add(p,h):
        if str(p) not in pins:pins[str(p)]=sha(p)
        check(pins[str(p)]==h,'源变化 '+p.name)
    add(WINDOW,'d52a9e9d4d11d3440e1f260e34f12edf59117fbd7b05ffa67199295e496d7aed')
    add(MASTER,read(WINDOW)['source'][str(MASTER)])
    db.read_parquet(str(MASTER)).create_view('master')
    for name,t in [('用途影响','imp'),('证据区间','seg')]:
        r=WINDOW.parent/(name+'.parquet')
        add(r,read(WINDOW)['files'][r.name]);db.read_parquet(str(r)).create_view(t)
    f=O.parent/'因子历史库/规划与交接/2015-2025/公共输入候选索引.json'
    add(f,'d9725d41187cdb734621dcb000046b8208dae6f3716a7861c7d132794209676d')
    p=Path(read(f)['price']['path']);add(p,read(f)['price']['manifest_sha256'])
    d=read(p);a=O.parent/'因子历史库/公共输入/行情核对/full-daily-v1-r2/行情核对.json'
    add(a,'2e9e7ebf8609f559eec8bbf54c5772597f968a37ddbb7e2889ec5f799d381c9d')
    ledger=a.parent/'输入摘要.json';add(ledger,read(a)['input_sha256'])
    check(read(a)['snapshot']==d['snapshot_id'] and not any(read(a)['mismatches'].values()) and
       d['calendar']['sha256']==sha(CAL),'旧输入')
    for k,h in read(ledger).items():add(Path(k),h)
    paths=[item['path'] for item in d['partitions']]
    check(len(paths)==64 and set(paths+[d['source']['path']])<=set(pins),'原行情')
    db.read_parquet(paths,hive_partitioning=False).create_view('trial_bars')
    add(CAL,d['calendar']['sha256'])
    with gzip.open(CAL,'rt') as f: days=[r['session_date'] for r in csv.DictReader(f)]
    check(days==sorted(set(days)),'交易日')
    ends=list({d[:7]:d for d in days}.values())
    q=db.execute
    q('create temp table sessions(dt varchar, earlier varchar)')
    q('insert into sessions select unnest(?),unnest(?)',[days[10:],days[:-10]])
    add(SRC/'范围.json',read(WINDOW)['source'][str(SRC/'范围.json')])
    for lane in ('price188','month56'):
        paths=[]
        for r in read(SRC/'范围.json')['files'].values():
            if r['lane']!=lane:continue
            path=Path(r['output']['path']);add(path,r['output']['sha256']);paths.append(str(path))
            rec=path.with_suffix('.json');add(rec,r['receipt']);b=read(rec)
            cfg=path.parent/'输入.json';add(cfg,b['binding']);v=read(cfg)
            check(b['sha256']==r['output']['sha256'] and v.get('price',v.get('prices'))==pins[str(a)],'旧回执')
            if lane=='month56':
                m=next(j for j,s in enumerate(ends) if s[:7]==r['month'])
                check(b['endpoint_dates']==ends[m-12:m],'月末序列')
        check(len(set(paths))==len(paths)==132,'月份')
        db.read_parquet(paths,hive_partitioning=False).create_view(lane)
    q('create temp table months(dt varchar, ds varchar[])')
    q('insert into months select unnest(?),unnest(?)',[ends[12:],[ends[i-12:i] for i in range(12,len(ends))]])
    add(STOCKS,'f5a30a16338de64b929a8ecfc358e31718eefc1d717df9988c28c1efee884a4f')
    paths=[]
    for k,h in read(STOCKS)['files'].items():
        if any(f'/year={yr}/' in k for yr in range(2014,2026)):add(Path(k),h);paths.append(k)
    check(len(paths)>=12,'新版行情')
    db.read_parquet(paths,hive_partitioning=False).create_view('curr')
    q("""create temp table origin as select file_row_number pos,ticker,date,close,closeadj
        from read_parquet(?,file_row_number=true) where ticker in (select distinct ticker from trial_bars
        where permaticker in (select id from e))""",[d['source']['path']])
    return pins,d['snapshot_id']
def assess(db):
    q=db.execute
    def facts(sql):return [list(z) for z in q(sql).fetchall()]
    q("""create temp table dates0 as with both0 as (
        select e.*,unnest([lag_day,e.d]) dt,unnest([lag_source_row_id,current_source_row_id]) pos,
           unnest([lag_close,current_close]) px,modeled_roc_pct val,release_state state0 from e
        join price188 t on t.security_id='SHARADAR:'||e.id and t.observation_date=e.d and t.cutoff_utc=e.cutoff_utc and t.numerical_status=e.old_state
        join sessions c on c.dt=e.d and c.earlier=t.lag_day where e.purpose='ROC10'
        union all
        select e.*,unnest(c.ds),unnest(source_row_ids),unnest(closeadj),modeled_return,release_state from e
        join month56 t on t.security_id='SHARADAR:'||e.id and t.observation_date=e.d and t.cutoff_utc=e.cutoff_utc and t.numerical_status=e.old_state
        join months c on c.dt=e.d where e.purpose='MOM12_1' and len(closeadj)=12 and len(source_row_ids)=12)
      select b.*,z.source_symbol,z.unit_start,z.unit_end from both0 b left join x z on
       b.id=z.id and b.d=z.d and b.purpose=z.purpose and b.dt>=z.unit_start and b.dt<z.unit_end""")
    check(facts("select count(*),count(distinct (id,d,purpose,dt)) from dates0")==[[2468,2468]],'价格行数')
    q("""create temp table verified as select e.*,m.ticker,t.ticker old_ticker,o.ticker archive_ticker,o.date archive_date,t.source_row_id,
         if(e.purpose='ROC10',t.close,t.closeadj) bucket_px,if(e.purpose='ROC10',o.close,o.closeadj)::double archive_px,
         if(e.purpose='ROC10',v.close,v.closeadj)::double current_px
       from dates0 e join master m on m.permaticker=e.id::varchar and m.price_role='stocks'
       left join trial_bars t on t.permaticker=e.id and t.date=e.dt::date
       left join origin o on o.pos=e.pos left join curr v on v.ticker=m.ticker and v.date=e.dt""")
    check(facts("""select count(*),countif(px is distinct from archive_px or px is distinct from bucket_px
       or pos is distinct from source_row_id or (pos is not null and (old_ticker is distinct from archive_ticker or archive_date is distinct from dt))) from verified""")==[[2468,0]],'原价行')
    q("""create temp table bykey as select id,d,purpose,cutoff_utc,asof_day,old_state,new_risk,hits,count(*) points,
       count(pos) n_price,countif(source_symbol is not null) tied,countif(source_symbol is not null and pos is not null) tied_price,
       countif(px is distinct from current_px) changes,countif(val is not null) actual,false eligible from verified group by all""")
    check(facts("""select count(*),countif(hits<>tied or (old_state='VALID' and (actual<>points or n_price<>points or tied_price<1))),
       countif(new_risk and actual>0),countif(actual>0) from bykey""")==[[389,0,28,253]],'已用')
    q("""create temp table appended as select e.id,e.d,e.asof_day,e.purpose,0 input_mask,
       'UNIT_WINDOW' venue_hold,case when e.old_state='VALID' then 'UNIT_PRICE' else 'UNIT_WINDOW_HELD' end stage0
       from e where e.prior_stage is null""")
    q("create temp table merged as select * from oldq union all by name select * from appended")
    check(facts("select count(*),count(distinct (id,d,purpose)) from merged")==[[214587,214587]],'用途并集')
    check(facts("select count(*),countif(old_state<>'MISSING_SEED') from e where purpose='NATR14'")==[[6940,0]],'缺种子')
    q("""create temp table tail_keys as select a.*,t.sym,t.sym0 as before_symbol,m.stage0,false eligible from a join tail0 t using(id,d,asof_day,cutoff_utc)
          left join merged m using(id,d,asof_day,purpose)""")
    check(facts('select count(*),countif(stage0 is null) from tail_keys')==[[10,1]],'末端')
    return dict(counts=facts("select purpose,new_risk,old_state,count(*),sum(tied_price),sum(changes) from bykey group by 1,2,3 order by 1,2,3"),
        daily=facts("select purpose,old_state,count(*) from e group by 1,2 order by 1,2"),
        tail=facts("select purpose,old_state,stage0,count(*) from tail_keys group by 1,2,3 order by 1,2,3"),
        numeric=facts("select purpose,old_state,count(*) from a where role0='NEW' group by 1,2 order by 1,2"))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins,old=prepare(db);stats=assess(db)
        files=persist(db,Path(tmp),[('逐端点','verified','id,d,purpose,dt'),('价格引用','bykey','id,d,purpose'),('尾部依赖','tail_keys','id,d,purpose'),('复验并集','merged','id,d,purpose')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,baseline=old,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
