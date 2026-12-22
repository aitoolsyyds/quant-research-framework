"""Trace all daily diagnostic rows to filing candidates, timing, stock class and prior-key changes."""
import argparse
from collections import Counter
import csv
import json
import sqlite3
import tempfile
from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo
from center import V,M,guard,sha,read,check,external_output_lock
from evidence import save_new,commit,acquisition
from quote_check import checked_manifest
from governance import WORK,RULE,QUEUE,PLAN,DB
from daily_rebuild import OUT as MAIN,RAW,by_year,POLICY as PRIOR
from daily_intervals import OUT as ALT
from daily_receipt import TARGET as CERT
from fiscal_link import OUT as LINK
from fiscal_period_coverage import OUT as PERIOD
from version_delta import OUT as DELTA
from normalize import connect

SCRIPT=Path(__file__)
OUT=WORK/'每日时点与版本依赖'/sha(SCRIPT)[:16]
POLICY=dict(PRIOR,目标='追溯每日七项诊断的滚动报表、接收时点、版本变化和可能受影响的分母。量化两种企业价值假设都无法解释的键。',
 范围='全部当前 D006 键和 12 月 1 日旧包独有的键。关联当日 D003、ART 报告及对应 SEC 目录。旧有独有不混入当前分母。',
 输入='冻结任务、两次独立复算、当前及旧证券、行情、财务与每日差分、SEC 定期登记与时间争议原件。',
 输出='按年逐键保存申报候选、证券关联、参照时段、版本变化、字段变化位和受影响范围，旧版独有另计。',
 判断规则='只对单一 CIK 与当日同报告期唯一申报候选对照接收时间。冲突时只使用有原件支持的接收时刻。索引恰为纽约午夜时按缺时钟单列，不认定为盘前。按纽约当地时钟分段，16 点为固定诊断边界，不代表每一天的实际收盘。价格、股数、净债务及各分母分别查变。',
 核验依据='按键查关联证据。对比两个原快照，已知输入变化不能证明变化原因。缺供应商实际可用时间仍为 D。ADR、股权类别和复权只作为定位线索。',
 容差='主键、秒和版本位图严格对应。事件时区用纽约夏令时转换，缺精确时间禁止代填。',
 业务边界='当前证券主档及当期代码只提供候选关系。SEC 时间不是供应商到达时间。本次没有改数、不选策略、不授历史使用资格。',
 修复方法='检查同一证券原申报、历史股本变动、复权生效时刻及版本修订。隔离无法证实历史连续性的行。',
 关联影响='Q14、Q21、Q15。市值关系影响七项；债务现金影响 EV、EV/EBIT、EV/EBITDA，其余项目按对应分母。新增删除按键差异列示，不暗示经济含义。',
 独立验收='按时区库复核同日报告时刻，差分计数与旧、新总量和字段变化对账。逐年复核关联键及所有试算交叉格，历史口径和影响另验。',
 完成条件='覆盖所有当前键与旧独有键，按接收和披露阶段分类。核对到达、身份、股份及实际下游前只登记部分。')
NY=ZoneInfo('America/New_York')
TABLES=['daily','stocks','fundamentals']

def config():
    guard(OUT,10<<30)
    first=read(MAIN/'范围.json')
    target=read(CERT)
    check(sha(QUEUE)==read(PLAN)['artifacts'][QUEUE.name] and
         all(sha(Path(k))==v for k,v in target['evidence'].items()),'daily evidence')
    with QUEUE.open(encoding='utf-8-sig') as f:
        jobs=[r for r in csv.DictReader(f) if r['dataset']=='daily' and r['parent'] in ('Q14','Q21')]
    for p in ('Q14','Q21'):
        check({r['input']:r['expected_sha256'] for r in jobs if r['parent']==p}==first['inputs']['daily'],'plans')
    daily=by_year(first['inputs']['daily'])
    check(all(sha(Path(k))==v for k,v in first['inputs']['daily'].items()),'daily')
    link=LINK/'回查/回读.json'
    base=LINK/'依据.json'
    check(sha(base)==read(link)['binding'] and all(sha(link.parent/p)==h for p,h in read(link)['files'].items())
          and all(sha(Path(k))==v for k,v in read(base)['sec'].items()),'filing inputs')
    dates=max(PERIOD.glob('定期核对-*.json'),key=lambda p:len(read(p)['records']))
    check(not read(dates)['waiting'] and read(dates)['binding']==sha(PERIOD/'范围.json') and
          read(PERIOD/'范围.json')['link']==sha(link),'periodic candidate')
    version=DELTA/'规则与范围.json'
    patches={}
    for t in TABLES:
        bound=DELTA/t/'历史对账.json'
        check(sha(version)==read(bound)['policy'],'version config')
        old,=[p for p in read(bound)['pairs'] if Path(p).parent.name=='raw']
        pair,=[p for p in bound.parent.glob('*/版本差异.json') if sha(p)==read(bound)['pairs'][old]]
        details=pair.parent/'版本对.json'
        check(sha(details)==read(pair)['policy'] and read(details)['path']==old and
              sha(Path(old))==read(details)['reference']['sha256'],'archive')
        keys={}
        for name,h in read(pair)['parts'].items():
            f=pair.parent/name/'回读.json'
            loc=f.parent/'键.parquet'
            check(sha(f)==h and read(f)['digest']==sha(loc),'delta')
            keys[name.removeprefix('year=')]=str(loc)
        patches[t]=dict(pair=str(pair),hash=sha(pair),source=sha(bound),keys=keys,fields=read(details)['field_order'])
    refs=[CERT,MAIN/'范围.json',ALT/'全期复核.json',link,base,dates,PERIOD/'范围.json',version]
    return dict(policy=POLICY,program=sha(SCRIPT),plan=sha(PLAN),queue=sha(QUEUE),version=RULE,snapshot=V,
          sources={str(p):sha(p) for p in refs},dates=str(dates),years=daily,patches=patches,tasks=jobs,tickers=checked_manifest("tickers",acquisition()["tables"]))

def changed(fields,names):
    return '('+' or '.join("substr(field_mask,"+str(fields.index(k)+1)+",1)='1'" for k in names)+')'

def stage(db,cfg,folder):
    def view(path,name):
        db.read_parquet(path,hive_partitioning=False).create_view(name)
    db.execute("set timezone='UTC'")
    check(db.execute("""select countif(timezone('America/New_York',instant::timestamptz)::time='00:00:00')
          from (values ('1998-07-10T04:00:00Z'),('1998-12-23T05:00:00Z'),('2025-07-31T20:01:01Z')) t(instant)""").fetchall()==[(2,)],'DST')
    view(str(LINK/'回查/快照逐键.parquet'),'links')
    view(list(read(LINK/'依据.json')['sec']),'stamps')
    view(list(cfg['patches']['fundamentals']['keys'].values()),'edits')
    first=read(MAIN/'范围.json')
    first['inputs']['tickers']=cfg['tickers']
    for t in ('fundamentals','tickers'):
        check(all(sha(Path(k))==v for k,v in first['inputs'][t].items()),'files')
        view(list(first['inputs'][t]),t)
    periods=read(PERIOD/'范围.json')
    fixes=[]
    for k,h in read(Path(cfg['dates']))['records'].items():
        f=PERIOD/'逐件'/(k+'.json')
        j=periods['items'][k]['job']
        e=read(f)['evidence']
        check(sha(f)==h and sha(Path(e['path']))==e['file'] and e['status'] in ['NO_CLOCK','OLD_NY'],'original')
        if e['status']=='OLD_NY':
            local=datetime.fromisoformat(j['old']).astimezone(NY).strftime('%Y%m%d%H%M%S')
            check(e['clock'] in (local,[local]),'resolution')
        fixes.append((j['cik'],j['acc'],j['new'],j['old'] if e['status']=='OLD_NY' else None))
    db.execute('create temp table fix(cik varchar,acc varchar,new_stamp varchar,supported varchar)')
    db.executemany('insert into fix values (?,?,?,?)',fixes)
    db.execute("""create temp table vintage as select ticker,date,reportperiod,field_mask,state from edits where dimension='ART'""")
    db.execute("""create temp table old_reports as
        with originals as (select l.ticker,l.date,l.reportperiod from links l left join vintage e using(ticker,date,reportperiod)
           where l.dimension='ART' and e.state is distinct from 'NEW_ONLY'
           union all select ticker,date,reportperiod from vintage where state='OLD_ONLY')
           select ticker,date::date old_date,min(reportperiod)::date old_period,count(*) choices from originals group by 1,2""")
    fields=cfg['patches']['fundamentals']['fields']
    bits=','.join(f"{changed(fields,names)} as {name}" for name,names in [
        ('shares',['sharesbas','sharefactor']),('debt',['debtusd','cashnequsd']),('pb',['equityusd']),
        ('ps',['revenueusd']),('pe',['netinccmnusd']),('evebit',['ebitusd']),('evebitda',['ebitdausd'])])
    db.execute(f"""create temp table reports as
         with possible as (select distinct cik,accessionNumber,filingDate,reportDate,form,acceptanceDateTime from stamps)
         select l.ticker,l.date::date as filed,l.reportperiod::date as period,l.cik,l.security_id,l.link_state,l.matching,
           l.possible_id,s.form,s.acceptanceDateTime indexed_utc,
           case when f.acc is not null then f.supported else s.acceptanceDateTime end accepted_utc,
           case when f.acc is not null then if(f.supported is null,'NO_CLOCK','HEADER') when s.cik is not null then 'INDEX' else 'UNRESOLVED' end clock_source,
           timezone('America/New_York',accepted_utc::timestamptz) local_time,
           b.sharefactor,b.sharesbas,b.lastupdated as report_updated,
           e.state report_change,e.field_mask,{bits}
         from links l join fundamentals b using(ticker,dimension,date,reportperiod)
         left join possible s on s.cik=l.cik and s.accessionNumber=l.possible_id and l.date=s.filingDate and l.reportperiod=s.reportDate
         left join fix f on f.cik=s.cik and f.acc=s.accessionNumber and f.new_stamp=s.acceptanceDateTime
         left join vintage e on e.ticker=l.ticker and e.date=l.date and e.reportperiod=l.reportperiod
         where l.dimension='ART'""")
    expected=db.execute("select count(*),count(possible_id),countif(disputed_day>0 and same_day=1) from links where dimension='ART'").fetchone()
    check(db.execute("""select count(*),count(indexed_utc),countif(clock_source in ('HEADER','NO_CLOCK')) from reports""").fetchone()==expected,'candidate coverage')
    check(not db.execute("select ticker,filed from reports group by all having count(*)<>1 limit 1").fetchone(),'candidate uniqueness')
    file=folder/'报表关联.parquet'
    if not file.exists():
        with tempfile.TemporaryDirectory(dir=folder) as tmp:
            temp=Path(tmp)/file.name
            db.execute(f"copy (select * from reports order by ticker,filed) to '{temp}' (format parquet,compression zstd)")
            temp.rename(file)
    view(str(file),'persisted')
    for x,y in [('persisted','reports'),('reports','persisted')]:
        check(not db.execute(f'select * from {x} except all select * from {y} limit 1').fetchone(),'report readback')
    entries=db.execute("select distinct accepted_utc, local_time from reports where accepted_utc is not null")
    while batch:=entries.fetchmany(20000):
        check(all(datetime.fromisoformat(k).astimezone(NY).replace(tzinfo=None)==v for k,v in batch),'independent time')
    return sha(file)

def build(d,cfg,y,folder):
    for t,k in [('daily','daily_delta'),('stocks','px_delta')]:
        d.read_parquet(cfg['patches'][t]['keys'][y],hive_partitioning=False).create_view(k,replace=True)
    for p,k in [(MAIN/y/'每日核对.parquet','first'),(ALT/y/'企业价值顺序.parquet','second'),(cfg['years'][y],'daily')]:
        d.read_parquet(str(p),hive_partitioning=False).create_view(k,replace=True)
    check(sha(MAIN/y/'每日核对.parquet')==read(MAIN/y/'回读.json')['sha256'] and sha(ALT/y/'企业价值顺序.parquet')==
           read(ALT/y/'原式复核.json')['file'],'original diagnostics')
    pos=cfg['patches']['stocks']['fields'].index('close')+1
    d.execute(f"""create or replace temp table exposure as
      with keyed as (select coalesce(a.ticker,x.ticker) as ticker,coalesce(a.trade_day,x.date::date) trade_day,
         a.filed,a.period,a.same_day,a.marketcap,a.ev,a.no_price,x.state as day_state,x.field_mask as day_mask
         from first a full join daily_delta x on a.ticker=x.ticker and a.trade_day=x.date::date),
      stamped as (select k.*,h.old_date,h.old_period,h.choices from keyed k asof left join old_reports h
             on k.ticker=h.ticker and k.trade_day>=h.old_date)
      select k.*,v.snapped,q.lastupdated update_day,t.category stock_hint,t.exchange exchange_hint,
         b.state as price_state,substr(b.field_mask,{pos},1)='1' as quote_changed,
         case when day_state='OLD_ONLY' then 'REMOVED' when day_state='NEW_ONLY' then 'ADDED'
              when choices>1 then 'AMBIGUOUS_PRIOR'
              when old_date is distinct from k.filed or old_period is distinct from k.period then 'REPORT_SWITCH'
              when b.state='NEW_ONLY' or b.state='OLD_ONLY' then 'QUOTE_SWITCH'
              when r.shares or quote_changed then 'CAP_INPUT'
              when r.debt then 'DEBT_CASH'
              when r.pb or r.pe or r.ps or r.evebit or r.evebitda then 'RATIO_INPUT'
              else 'NO_TRACKED_CHANGE' end dependency,
         case when day_state='OLD_ONLY' then 'OLD_ONLY' when k.filed is null then 'NO_ART'
              when r.possible_id is null then r.matching when r.local_time is null then 'NO_CLOCK'
              when r.clock_source='INDEX' and r.local_time::time=time '00:00:00' then 'MIDNIGHT_UNPROVEN'
              when r.local_time::date<k.trade_day then 'PRIOR_DAY'
              when r.local_time::date>k.trade_day then 'AFTER_DAY'
              when r.local_time::time<time '09:30:00' then 'BEFORE_0930'
              when r.local_time::time<time '13:00:00' then '0930_TO_1300'
              when r.local_time::time<time '16:00:00' then '1300_TO_1600'
              else 'FROM_1600' end as timing,
         (r.sharefactor::double<>1) as factor_not_one, false as eligible
        from stamped k left join reports r on r.ticker=k.ticker and r.filed=k.filed and r.period=k.period
        left join second v on v.ticker=k.ticker and v.trade_day=k.trade_day
        left join px_delta b on b.ticker=k.ticker and b.date=k.trade_day::varchar
        left join tickers t on t.ticker=k.ticker and t."table"='stocks'
        left join daily q on q.ticker=k.ticker and q.date=k.trade_day::varchar""")
    stats=d.execute("""select count(*),count(distinct(ticker,trade_day)),countif(day_state='OLD_ONLY'),countif(day_state='NEW_ONLY'),
        countif(day_state='CHANGED'),countif(same_day),countif(ev=3 and snapped=2),countif(timing is null or eligible),
        countif((day_state is distinct from 'OLD_ONLY')<>(snapped is not null and update_day is not null and marketcap is not null))
        from exposure""").fetchone()
    n,unique,removed,added,changed,same,both,bad,unlinked=stats
    meta=read(Path(cfg['patches']['daily']['pair']).parent/('year='+y)/'回读.json')
    check(n==unique and not bad and not unlinked and n-removed==meta['new'] and n-added==meta['old']
         and [removed,added,changed]==[meta['delta'].get(k,0) for k in ('OLD_ONLY','NEW_ONLY','CHANGED')],'annual version')
    check(d.execute("""select countif(same_day),countif(c0=3 and c1=2) from
         (select same_day,ev c0,snapped c1 from first join second using(ticker,trade_day))""").fetchone()==(same,both),'annual totals')
    file=folder/'暴露.parquet'
    d.execute(f"copy (select * from exposure order by ticker,trade_day) to '{file}' (format parquet,compression zstd)")
    d.read_parquet(str(file)).create_view('saved',replace=True)
    for x,y2 in [('saved','exposure'),('exposure','saved')]:
        check(not d.execute(f'select * from {x} except all select * from {y2} limit 1').fetchone(),'disk')
    check(not d.execute("""select ticker,trade_day from saved where day_state is distinct from 'OLD_ONLY'
        except all select ticker,date::date from daily limit 1""").fetchone(),'keys')
    check(not d.execute("""select ticker,date,state,field_mask from daily_delta except all select ticker,trade_day::varchar,day_state,day_mask
           from saved where day_state is not null limit 1""").fetchone(),'field deltas')
    return dict(rows=n,removed=removed,added=added,changed=changed,same=same,both=both,file=sha(file))

def run(requested,register):
    cfg=config()
    OUT.mkdir(parents=True,exist_ok=True)
    rule=save_new(OUT/'范围.json',cfg)
    parts={}
    check(set(requested)<=set(cfg['years']),'years')
    with connect() as d:
        reports=stage(d,cfg,OUT)
        for y in sorted(cfg['years']):
            folder=OUT/y
            if requested and y not in requested and not folder.exists():
                continue
            p=folder/'回读.json'
            guard(folder,6<<30)
            if not folder.exists():
                with tempfile.TemporaryDirectory(dir=OUT) as tmp:
                    record=build(d,cfg,y,Path(tmp))
                    check(cfg['program']==sha(SCRIPT),'script')
                    save_new(Path(tmp)/p.name,dict(record,binding=rule,reports=reports,eligible=False))
                    Path(tmp).rename(folder)
                    print(y,record['rows'],flush=True)
            r=read(p)
            check(r['binding']==rule and r['reports']==reports and r['file']==sha(folder/'暴露.parquet'),'report')
            parts[y]=sha(p)
        if len(parts)!=len(cfg['years']):
            check(not register,'incomplete')
            return
        files=[str(OUT/y/'暴露.parquet') for y in parts]
        d.read_parquet(files,hive_partitioning=False).create_view('current_exposure')
        def counts(expr,cond='true'):
            return dict(d.execute(f"select {expr},count(*) from current_exposure where {cond} group by 1 order by 1").fetchall())
        times=counts('timing')
        dep=counts('dependency')
        affected=counts('dependency',"day_state='CHANGED' and contains(substr(day_mask,2),'1')")
        share=counts("case when stock_hint like 'ADR%' then 'ADR' when stock_hint like '%Class' then 'SHARE_CLASS' when stock_hint is null then 'UNKNOWN' else 'OTHER' end",'marketcap=3')
        keys=d.execute("""select count(*),countif(same_day),countif(ev=3 and snapped=2),countif(marketcap=3 and ev=3 and snapped=2),
           countif(factor_not_one and marketcap=3),countif(same_day and timing='FROM_1600'),countif(same_day and timing='AFTER_DAY')
           from current_exposure where timing<>'OLD_ONLY'""").fetchone()
    proof=read(CERT)
    check(keys[:3]==(proof['stats']['rows'],proof['stats']['same_day'],proof['ev_order']['still_outside'])
          and sum(share.values())==proof['groups']['marketcap']['OUTSIDE'],'overall denominators')
    states={r['id']:'PARTIAL' for r in cfg['tasks']}
    out=OUT/'时间和依赖证据.json'
    data=dict(plan=sha(PLAN),snapshot=V,version=RULE,binding=rule,reports=reports,parts=parts,states=states,
              time=times,dependencies=dep,changed_amounts=affected,capital=share,current=keys[0],same_day=keys[1],
              ev_both=keys[2],marketcap_and_ev=keys[3],nonunit_sharefactor=keys[4],same_day_from_1600=keys[5],
              same_day_after_date=keys[6],eligible=False,applied=0,limits=['仅登记所选财报能否与申报及时间对上，SEC 受理时间不证明公开或供应商到达。',
              '依赖按优先顺序归因，明细保留变化位。版本改动不等于已证实错误。旧代码、当前主档不是历史身份。'])
    digest=save_new(out,data)
    if register:
        commit({k:(s,out) for k,s in states.items()})
        with sqlite3.connect(DB.as_uri()+'?mode=ro',uri=True) as db:
            check({k:json.loads(p) for k,s,p in db.execute("select id,state,evidence from work_units where version=?",(RULE,))
               if k in states and s=='PARTIAL'}=={k:dict(path=str(out),sha256=digest) for k in states},'binding')
    print(digest,len(states),times,dep,share,keys,flush=True)

if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('year',nargs='*')
    p.add_argument('--register',action='store_true')
    args=p.parse_args()
    with external_output_lock(M/'每日时点与版本依赖.lock'):
        run(args.year,args.register)
