"""Materialize candidate missing days separately from actual rows and issuer eligibility."""
from collections import Counter
import csv
from pathlib import Path
import re
import sys
import tempfile
from center import M,V,guard,read,check,sha,external_output_lock
from governance import WORK,RULE,PLAN,QUEUE
from evidence import acquisition,save_new
from quote_check import checked_manifest
from normalize import connect

SCRIPT=Path(__file__)
OUT=WORK/'交易日逐键'/sha(SCRIPT)[:16]
CAL=Path('因子研究与量化选股/研究数据/纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz').resolve()
DATA=('stocks','funds','daily','metrics')
POLICY={
'目标':'按交易日参考和实际行情逐证券查缺日及意外日期，定位整行缺失和数据频率差异。',
'范围':'四张含价格观察日的表所有分区。股票和基金按主档首末价日，每日基本面按实际覆盖内部及与股价的双向差，价格统计只核最新观察。',
'业务边界':'交易日参考为 XNAS 别名对应的 XNYS 日历，不证明逐证券应交易、实际停牌或资格。缺口限制使用，不能据此补价。',
'输入':'冻结主档及全部价格日期、独立报价日期证据、交易日表及其版本证明，原始定义与规则队列。',
'输出':'年度证券范围、缺日候选、非参考日、实际有无同日行情、边界及其他表未配对行，按原键回查。',
'判断规则':'应检日期由日历与首末边界生成。只在确有参考范围内作差。保留跨度外的记录和无对应永久标识的诊断。',
'核验依据':'完整键多重集，参考日历、主档、实际行情及同代码 Kibot 日期提示。不能用同一供应商的两个表相互证明正确。',
'容差':'日期与行数零偏差，跨年连续。收盘缺失不等同当日真实零收益，价格统计没有逐日输出要求。',
'异常分类':'主档之外、非参考交易日、内部缺口、跨表缺键、统计末价日期差异、同代码其他报价有无，分别列示。',
'修复方法':'核对停复牌、上市和注销、交易所与代码有效期、原始价格和当时可见版本。区分无记录和不适用。',
'修复边界':'不前填，不制造停牌记录，不从缺口推断退市。缺独立证明继续限制用途。',
'关联影响':'Q05、Q19、Q22、Q15、Q03 和 Q04 以及行情、收益和统计窗口。',
'独立验收':'按年度验证原始完整键反向重建参考日集合，再核对独立日期计数、两侧差集与最后价格。',
'失败恢复':'按年度暂存，程序、原始分区及参考日历摘要一致才复用。全部受保护写入外盘。',
'完成条件':'所有实际键归类和预期候选逐项查明后方可按用途验收。本轮仅登记部分。',
'持续维护':'新主档、日历、行情和独立来源变动后重验受影响证券、年度和邻接边界。'}

def context():
    check(len(POLICY)==16 and sha(QUEUE)==read(PLAN)['artifacts'][QUEUE.name],'policy')
    proof=acquisition()['tables']
    paths={k:checked_manifest(k,proof) for k in (*DATA,'tickers','descriptions')}
    cal=read(CAL.with_name('calendar_provenance.json'))
    check(sha(CAL)==cal['sha256'] and cal['resolved_calendar']=='XNYS','schedule')
    k,=(WORK/'行情参照').glob('Kibot-*')
    q=read(k/'核对索引.json')
    check(q['binding']==sha(k/'规则与范围.json') and q['receipts']['raw']==sha(k/'raw.json')
         and sha(k/'raw.parquet')==read(k/'raw.json')['sha256'],'third-party source')
    with QUEUE.open(encoding='utf-8-sig') as f:
        jobs=[r for r in csv.DictReader(f) if r['dataset'] in DATA and r['parent'] in ('Q05','Q19','Q22')
              and (r['parent']!='Q22' or r['dataset'] in ('metrics','daily'))]
    for t in DATA:
        for group in ('Q05','Q19','Q22'):
            if group=='Q22' and t in DATA[:2]:
                continue
            check({r['input']:r['expected_sha256'] for r in jobs if r['parent']==group and r['dataset']==t}==paths[t],'jobs')
    return dict(snapshot=V,version=RULE,plan=sha(PLAN),program=sha(SCRIPT),inputs=paths,policy=POLICY,
            jobs=[j['id'] for j in jobs],schedule=cal,kibot=str(k/'raw.parquet'),reference=sha(k/'核对索引.json'),
            rows={k:proof[k]['rows'] for k in DATA})

def load(db,cfg):
    for k,paths in cfg['inputs'].items():
        db.read_parquet(list(paths),hive_partitioning=False).create_view(k)
    db.read_parquet(cfg['kibot'],hive_partitioning=False).create_view('kibot')
    db.execute('create temp table sessions as select session_date as day from read_csv(?,all_varchar=true)',[str(CAL)])
    check(db.sql('select count(*),count(distinct day) from sessions').fetchall()==[(cfg['schedule']['rows'],)*2],'calendar dates')
    desc=dict(db.sql("""select "table",description from descriptions where "table" in ('metrics','daily') and indicator='date'""").fetchall())
    check('most recent' in desc['metrics'] and 'trade date' in desc['daily'],'data frequency')
    db.execute("""create temp table master as
       select "table" as dataset,ticker,permaticker,firstpricedate lo,lastpricedate hi
       from tickers where "table" in ('stocks','funds')""")
    check(db.sql("""select count(*)=count(distinct ticker) and countif(try_cast(lo as date) is null or
       try_cast(hi as date) is null or lo>hi)=0 from master""").fetchall()==[(True,)],'master uniqueness')
    db.execute("""create temp table anchors as select * from master
        union all select 'daily',d.ticker,m.permaticker,min(d.date),max(d.date)
        from daily d left join master m using(ticker) group by d.ticker,m.permaticker""")
    check(db.sql("""select min(lo)>=(select min(day) from sessions) and max(hi)<=(select max(day) from sessions)
                     from anchors""").fetchall()==[(True,)],'calendar span')
    return sorted({int(re.search('/year=([0-9]+)/',p)[1]) for k in DATA[:3] for p in cfg['inputs'][k]})

def store(db,folder,source,name):
    file=folder/(name+'.parquet')
    db.execute('copy ('+source+') to ? (format parquet,compression zstd)',[str(file)])
    db.read_parquet(str(file),hive_partitioning=False).create_view('saved',replace=True)
    check(db.sql('select count(*) from saved').fetchall()==db.sql('select count(*) from ('+source+')').fetchall(),'stored '+name)
    return sha(file)

def stats(db,folder):
    db.execute("""create temp table latest as with a as (
         select 'stocks' as dataset,ticker,max(date) as last_date from stocks group by 2
         union all select 'funds',ticker,max(date) from funds group by 2)
      select coalesce(a.ticker,m.ticker) ticker,dataset,a.last_date,m.date as metric_date,
        case when a.ticker is null then 'NO_QUOTE' when m.ticker is null then 'NO_STATISTIC'
         when a.last_date<>m.date then 'NOT_LAST' when s.day is null then 'NON_REFERENCE' else 'DATE_ALIGNED' end diagnosis
       from a full join metrics m using(ticker) left join sessions s on s.day=m.date""")
    labels=dict(db.sql('select diagnosis,count(*) from latest group by 1').fetchall())
    check(db.sql('select count(*)=count(distinct ticker) from latest').fetchall()==[(True,)],'latest multiplicity')
    store(db,folder,'select * from latest','metrics')
    store(db,folder,'select * from anchors','范围')
    result=dict(metrics=labels,rows=db.sql('select count(metric_date) from latest').fetchall()[0][0])
    db.execute('drop table latest')
    return result

def year_check(db,year,folder,cfg):
    db.execute('create or replace temp table cal as select day from sessions where left(day,4)=?',[str(year)])
    db.execute('create or replace temp table refs as select ticker,date,flags from kibot where left(date,4)=?',[str(year)])
    summaries={}
    for table in DATA[:3]:
        files=[p for p in cfg['inputs'][table] if f'/year={year}/' in p]
        check(len(files)<=1,'unexpected partition')
        if not files:
            check(db.execute("""select count(*) from anchors a join cal c on c.day between a.lo and a.hi
                       where dataset=?""",[table]).fetchall()==[(0,)],'missing whole year')
            check(table=='daily','unanticipated missing source')
            db.execute('create or replace temp table actual as select ticker,date from daily where false')
        else:
            db.read_parquet(files,hive_partitioning=False).create_view('source',replace=True)
            db.execute('create or replace temp table actual as select ticker,date from source')
            check(db.execute('select count(*)=count(distinct (ticker,date)) and min(left(date,4))=? and max(left(date,4))=? from actual',
                               [str(year)]*2).fetchall()==[(True,)],'scope')
        if table=='stocks':
            db.execute('create or replace temp table stock_dates as select * from actual')
        db.execute("""create or replace temp table observed as
          select t.ticker,t.date,a.permaticker,
            case when a.ticker is null then 'NO_SPAN' when t.date<a.lo or t.date>a.hi then 'OUTSIDE_SPAN'
            when c.day is null then 'OFF_CALENDAR' else 'IN_RANGE' end as session_state
          from actual t left join cal c on t.date=c.day left join (select * from anchors where dataset=?) a using(ticker)""",[table])
        db.execute("""create or replace temp table possible as
           select ticker,day as date from anchors join cal on day between lo and hi where dataset=?""",[table])
        db.execute("""create or replace temp table holes as
          select p.*,b.date is not null kibot_symbol_day,b.flags kibot_flags,s.date is not null stock_day
          from (select * from possible anti join actual using(ticker,date)) p left join refs b using(ticker,date)
          left join stock_dates s using(ticker,date)""")
        counts=dict(db.sql('select session_state,count(*) from observed group by 1').fetchall())
        n,ref,stock=db.sql('select count(*),count(*) filter(kibot_symbol_day),count(*) filter(stock_day) from holes').fetchall()[0]
        span=db.sql('select count(*) from possible').fetchall()[0][0]
        check(sum(counts.values())==db.sql('select count(*) from actual').fetchall()[0][0] and
              n+counts.get('IN_RANGE',0)==span,'expected coverage')
        store(db,folder,'select * from holes',table+'-候选缺日')
        store(db,folder,"select * from observed where session_state<>'IN_RANGE'",table+'-范围例外')
        store(db,folder,"""select ticker,count(*) as n,min(date) as lo,max(date) as hi,
          countif(session_state='IN_RANGE') aligned from observed group by 1""",table+'-实有')
        summaries[table]=dict(actual=sum(counts.values()),possible=span,candidate_gaps=n,kibot_symbol_match=ref,
            on_stock_day=stock,**counts)
        if table=='daily':
            db.execute("""create or replace temp table delta as
              select coalesce(a.ticker,b.ticker) ticker,coalesce(a.date,b.date) as date,
                case when a.date is null then 'DAILY_ONLY' when d.ticker is null then 'NO_DAILY_SERIES'
                     when a.date<d.lo then 'BEFORE_DAILY' when a.date>d.hi then 'AFTER_DAILY'
                     else 'INSIDE_DAILY' end difference
              from stock_dates a full join actual b using(ticker,date)
              left join (select * from anchors where dataset='daily') d on d.ticker=a.ticker
              where a.date is null or b.date is null""")
            store(db,folder,'select * from delta','两表差异')
            summaries['cross']=dict(db.sql('select difference,count(*) from delta group by 1').fetchall())
    return summaries

def run(trial):
    guard(OUT,8<<30)
    OUT.mkdir(exist_ok=True,parents=True)
    cfg=context()
    rule=save_new(OUT/'规则.json',cfg)
    refs={}
    summary={k:Counter() for k in (*DATA[:3],'cross')}
    with connect() as db:
        years=load(db,cfg)
        todo=['latest']+([years[0],years[-1]] if trial else years)
        for part in todo:
            dest=OUT/str(part)
            if not dest.exists():
                guard(OUT,5<<30)
                with tempfile.TemporaryDirectory(dir=OUT) as temp:
                    folder=Path(temp)
                    result=stats(db,folder) if part=='latest' else year_check(db,part,folder,cfg)
                    files={p.name:sha(p) for p in folder.glob('*.parquet')}
                    check(sha(SCRIPT)==cfg['program'],'program')
                    save_new(folder/'回读.json',dict(rule=rule,part=part,summary=result,files=files))
                    folder.rename(dest)
            path=dest/'回读.json'
            item=read(path)
            check(item['rule']==rule and item['part']==part and all(sha(dest/k)==h for k,h in item['files'].items()),'receipt')
            refs[str(part)]=sha(path)
            if part=='latest':
                latest=item['summary']
                print(latest,flush=True)
            else:
                for k,s in item['summary'].items():
                    summary[k].update(s)
                print(part,{k:v.get('candidate_gaps') for k,v in item['summary'].items()},flush=True)
    if not trial:
        check(all(summary[k]['actual']==cfg['rows'][k] for k in DATA[:3]) and latest['rows']==cfg['rows']['metrics'],'coverage')
        print(save_new(OUT/'日历诊断.json',dict(rule=rule,summary={k:dict(v) for k,v in summary.items()},latest=latest,
                   parts=refs,eligible=False,applied=0)),summary)

if __name__=='__main__':
    check(sys.argv[1:] in ([],['--trial']),'mode')
    with external_output_lock(M/'交易日逐键.lock'):
        run('--trial' in sys.argv)
