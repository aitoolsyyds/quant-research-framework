"""Independent denominator and endpoint replay using the older census and quote-day indexes."""
from pathlib import Path
from tempfile import TemporaryDirectory
from center import M,O,check,guard,read,sha,write,external_output_lock
from label_endpoints_v31 import REPORT as PRIOR, KEYS, STOCK,TICK,BASE,LAYOUT,YEARS,pin
from label_inputs_check import SOURCE
from research_qualification import REPORT as U
from research_gp_packages import persist
from research_v31 import register,registry
from normalize import connect

SCRIPT=Path(__file__)
OUT=BASE/sha(SCRIPT)[:16]
REPORT=OUT/'独立复验与端点缺口归因.json'
EVENTS=O/'02_标准化数据/actions/20261213-r1/manifest.json'
ROOTS={PRIOR:'4ee27573aee5883380574bd98f1fa7e6c0b8001c07deb51011e92adc1e9994fd',
       U:'60aa890feb7d5ed16cfb419065e4c76370f8cb3c5f29aa2c5a7c8da0d1c01fdc',
       EVENTS:'d4184d8abd3130fde7c8c1819a6ce83362acc8c5a90cf829c20d91cef5f52254'}


def build(db):
    pins={}
    for p,h in ROOTS.items():
        pin(pins,p,h)
    for path,h in read(PRIOR)['pins'].items():
        pin(pins,path,h)
    for file,digest in read(EVENTS)['files'].items():
        pin(pins,file,digest)
    q=db.execute
    q("set timezone='UTC'")
    db.read_parquet(str(LAYOUT)).create_view('cal')
    db.read_parquet(list(read(STOCK)['files']),hive_partitioning=False).create_view('bars')
    db.read_parquet(list(read(TICK)['files']),hive_partitioning=False).create_view('master')
    db.read_parquet(list(read(EVENTS)['files']),hive_partitioning=False).create_view('actions')
    q("""create temp table ids as select ticker,permaticker::bigint sid,lastpricedate::date last_d
        from master where "table"='stocks'""")
    q("""create temp table counted as select * from (select freq,signal_day,horizon,reason,''::varchar entry_key,
         ''::varchar exit_key,0::bigint n from cal) where false""")
    q("""create temp table missing(sid bigint, signal_day date,freq varchar,horizon int,reason varchar,
        start_d date,stop_d date,entry_key varchar,exit_key varchar)""")
    q("""create temp table seen(sid bigint,d date,state varchar)""")
    q("""create temp table inquiry(sid bigint,freq varchar,signal_day date,decision_day date,
         issue varchar,restriction0 varchar,prior_state int)""")
    info=read(U)
    check(info['status']=='REVIEW_ONLY' and not info['applied'] and not info['eligible'] and
          all(not r[-1] for r in info['rows']),'qualifications')
    db.executemany('insert into inquiry values (?,?,?,?,?,?,?)',
        [(r[0],{'day':'short','month':'long'}[r[1]],r[2],r[3],r[10],r[11],r[5]) for r in info['rows']])
    q("alter table inquiry add column in_frozen_roster boolean default false")
    for year in YEARS:
        p=SOURCE/year/'输入状态.parquet'
        pin(pins,p,read(KEYS.parent/year/'分区.json')['pins'][str(p)])
        q("""create or replace temp table oldpop as select split_part(security_id,':',2)::bigint sid,
             d::date signal_day,if(monthly,'long','short') freq from read_parquet(?)""",[str(p)])
        q("""update inquiry a set in_frozen_roster=true from oldpop b where a.sid=b.sid and
            a.freq=b.freq and a.signal_day=b.signal_day""")
        q("""create or replace temp table observed as select i.sid,b.date::date d,count(*) instances
            from ids i join bars b using(ticker) where b.date between ? and ? group by 1,2""",
            [year+'-01-01',str(int(year)+2)+'-01-31'])
        q("""create or replace temp table points as select distinct sid,unnest([entry::date,endpoint::date]) d
            from oldpop join cal using(freq,signal_day)""")
        q("""create or replace temp table independent as select p.sid,p.d,case
             when p.sid not in (select sid from ids) then 'NO_MASTER'
             when p.d>?::date then 'AFTER_SNAPSHOT' when instances=1 then 'ONE_KEY'
             when instances is null then 'ABSENT' else 'MULTIPLE' end state
             from points p left join observed using(sid,d) where p.d is not null""",[read(STOCK)['last']])
        ep=PRIOR.parent/year/'端点存在性.parquet'
        check(not q("""select 1 from independent a full join read_parquet(?) b using(sid,d)
            where a.state is distinct from b.state limit 1""",[str(ep)]).fetchall(),'date keys')
        q('insert into seen select * from independent')
        q("""create or replace temp table evaluated as
            select p.sid,p.signal_day,p.freq,l.horizon,l.reason,l.entry::date start_d,l.endpoint::date stop_d,
            e.state entry_key,coalesce(x.state,'NO_CALENDAR') exit_key
            from oldpop p join cal l using(freq,signal_day)
            join independent e on p.sid=e.sid and l.entry::date=e.d
            left join independent x on p.sid=x.sid and l.endpoint::date=x.d""")
        q("""insert into counted select freq,signal_day,horizon,reason,entry_key,exit_key,count(*) n
             from evaluated group by all""")
        q("insert into missing select * from evaluated where entry_key<>'ONE_KEY' or exit_key<>'ONE_KEY'")
        print(year,flush=True)
    db.read_parquet([str(PRIOR.parent/y/'逐期端点组合.parquet') for y in YEARS]).create_view('original')
    for a,b in [('original','counted'),('counted','original')]:
        check(not q(f'select * from {a} except all select * from {b} limit 1').fetchall(),'window replay')
    check(q('select count(*),count(distinct (freq,signal_day,horizon,sid)) from missing').fetchall()==[(140600,140600)],'gap keys')
    check(q("select count(*),countif(sid<>636144) from missing where entry_key='NO_MASTER'").fetchall()==[(32,0)],'missing master')
    check(not q("""select sid,d from seen group by 1,2 having count(distinct state)>1 limit 1""").fetchall(),'cross year')
    q("""create temp table events0 as select i.sid,a.date::date eff,a.action,a.contraticker,a.value
        from actions a join ids i using(ticker) where a.action in ('delisted','voluntarydelisting','regulatorydelisting',
          'bankruptcyliquidation','acquisitionby','acquisitioncash','acquisitionstock','acquisitionelectcash',
          'acquisitionelectstock','mergerto','mergerfrom','spacmerger','tickerchangefrom','tickerchangeto',
          'exchangefrom','exchangeto','spinoff','spunofffrom')""")
    q("""create temp table details as with links as (
        select m.sid,m.freq,m.signal_day,m.horizon,
          min(e.eff) filter(where e.action like '%delist%' or e.action='bankruptcyliquidation') terminal,
          min(e.eff) filter(where e.action like 'acquisition%' or e.action like '%merger%') merger,
          min(e.eff) filter(where e.action like 'exchange%' or e.action like 'ticker%') change_d,
          min(e.eff) filter(where e.action in ('spinoff','spunofffrom')) spinoff
        from missing m left join events0 e on m.sid=e.sid and e.eff between m.signal_day and coalesce(m.stop_d,m.start_d)
        group by 1,2,3,4)
        select m.*,i.ticker,i.last_d,l.terminal,l.merger,l.change_d,l.spinoff,
           case when m.entry_key='NO_MASTER' then 'NO_MASTER'
                when m.exit_key='NO_CALENDAR' then 'NO_CALENDAR'
                when l.merger is not null then 'ACQUISITION_OR_MERGER'
                when l.terminal is not null then 'DELIST_OR_LIQUIDATION'
                when l.change_d is not null then 'SYMBOL_OR_EXCHANGE'
                when l.spinoff is not null then 'SPINOFF'
                when i.last_d<m.stop_d then 'AFTER_LAST_NO_EVENT'
                else 'OTHER_GAP' end lead,
           false resolved from missing m join links l using(sid,freq,signal_day,horizon)
            left join ids i using(sid)""")
    check(q("select count(*),countif(resolved) from details").fetchall()==[(140600,0)],'classification')
    counts=q("""select lead,count(*),count(distinct sid),countif(entry_key<>'ONE_KEY') from details group by 1 order by 1""").fetchall()
    risks=q("""select issue,freq,count(*),countif(in_frozen_roster) from inquiry group by 1,2 order by 1,2""").fetchall()
    return dict(script=sha(SCRIPT),step='04',pins=pins,formal=False,returns_read=False,applied=0,labels_released=0,
        scope='以旧版候选键重新构造全部观察期限，通过同版主档查行情日期，未读收益。只按信号日至观察终点的同代码行动分流。并购优先于退市，另保留各自日期。未确认结算或因果，不能作为历史特征。候选资格异议只记录，不改分母。',
        by_lead=[list(x) for x in counts],eligibility=[list(x) for x in risks],
        total=q('select sum(n) from counted').fetchall()[0][0],
        distinct_dates=q("select count(distinct (sid,d)) from seen").fetchall()[0][0])


def run():
    guard(OUT,6<<30)
    registry()
    with external_output_lock(M/'V3.1标签.lock'),connect() as db,TemporaryDirectory(dir=BASE) as tmp:
        doc=build(db)
        check(doc['total']==30450756,'denominator')
        if not OUT.exists():
            files=persist(db,Path(tmp),[('逐股缺口','details','freq,signal_day,horizon,sid'),
                ('历史资格异议','inquiry','freq,signal_day,sid,issue'),('逐期核对','counted','freq,signal_day,horizon,entry_key,exit_key')])
            write(Path(tmp)/REPORT.name,dict(doc,files=files))
            guard(OUT)
            Path(tmp).rename(OUT)
        saved=read(REPORT)
        check(saved==dict(doc,files=saved['files']) and len(saved['files'])==3,'replay')
        for name,h in saved['files'].items():
            check(sha(OUT/name)==h,'output')
    register('04','独立复验与端点缺口归因','PARTIAL',REPORT)
    print(REPORT,sha(REPORT),doc['by_lead'],doc['eligibility'],doc['distinct_dates'])


if __name__=='__main__':
    run()
