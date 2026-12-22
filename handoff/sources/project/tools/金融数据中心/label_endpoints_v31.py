"""Observation-axis integrity only. Project quote keys, never prices, returns, scores or ranks."""
from pathlib import Path
from tempfile import TemporaryDirectory
from center import O,M,guard,check,read,write,sha,external_output_lock
from label_keys_v31 import BASE,LAYOUT,YEARS,REPORT as KEYS,open_calendar,pin
from coverage_v31 import PAIRS
from label_inputs_check import SOURCE
from research_v31 import register
from research_gp_packages import persist
from normalize import connect

SCRIPT=Path(__file__)
OUT=BASE/sha(SCRIPT)[:16]
REPORT=OUT/'观察端点键与缺口.json'
SNAP=O/'02_标准化数据'
STOCK=SNAP/'stocks/20261213-r1/manifest.json'
TICK=SNAP/'tickers/20261213-r1/manifest.json'
BOUND={KEYS:'9e7bc750302169a104a4af4288db91f5af4be7bc2143ca09f5813f4fc0155c23',
       PAIRS:'7c9d6c1b0c56b4f4dc18f2e602b608bb4a9e782bab1edb3b9cbaa13667fdcacf',
       STOCK:'f5a30a16338de64b929a8ecfc358e31718eefc1d717df9988c28c1efee884a4f',
       TICK:'0398de923d6f3f23c590157d9543f3a8d59e288bfd178d336db27c4df8239fd8'}


def open_scope(db):
    pins=open_calendar(db)
    q=db.execute
    for p,h in BOUND.items():
        pin(pins,p,h)
    cfg=read(KEYS)
    for f,h in cfg['pins'].items():
        pin(pins,f,h)
    roster={}
    for yr in YEARS:
        parent=KEYS.parent/yr
        rec=read(parent/'分区.json')
        check(rec['year']==yr and rec['layout']==sha(LAYOUT) and not rec['returns_read'],'previous year')
        roster[yr]=pin(pins,parent/'观察键.parquet',rec['files']['观察键.parquet'])
    for ref,view in [(STOCK,'quotes'),(TICK,'master')]:
        files=[pin(pins,n,h) for n,h in read(ref)['files'].items()]
        db.read_parquet(files,hive_partitioning=False).create_view(view)
    q("""create temp table ids as select permaticker::bigint sid,ticker from master where "table"='stocks'""")
    check(q("select count(*),count(distinct sid),count(distinct ticker) from ids").fetchall()==[(21092,)*3],'master')
    check(q('select count(*) from quotes').fetchall()==[(read(STOCK)['rows'],)],'quotes')
    return pins,roster


def expected(db):
    q=db.execute
    periods=read(PAIRS)['periods']
    old={d:(cut,en,ex) for d,cut,en,ex in read(SOURCE/'观察覆盖.json')['dates']}
    data=[(f,d,r['clock'],r['counts']['total'],old[d][1]) for f,g in periods.items() for d,r in g.items()]
    q('create temp table scope0(freq varchar,signal_day date,cutoff timestamptz,n integer,legacy_entry timestamptz,primary key(freq,signal_day))')
    db.executemany('insert into scope0 values(?,?,?,?,?)',data)
    shifts=q("""select freq,count(*),countif(entry<>legacy_entry),countif(entry<legacy_entry),sum(n)
       from layout join scope0 using(freq,signal_day,cutoff) where horizon=1 group by 1 order by 1""").fetchall()
    check(shifts==[('long',132,132,132,346942),('short',2766,0,0,7265747)],'clock migration')
    return [list(r) for r in shifts]


def partition(db,yr,roster,pins):
    guard(OUT,6<<30)
    folder=OUT/yr
    receipt=folder/'核对.json'
    q=db.execute
    q("""create or replace temp table pop as select freq,signal_day,substr(security_id,10)::bigint sid,cutoff
       from read_parquet(?) where not eligibility_verified and not returns_opened""",[roster])
    check(q("""select count(*),count(distinct (freq,signal_day,sid)) from pop""").fetchall()==[(read(KEYS.parent/yr/'分区.json')['keys'],)*2],'ids')
    check(not q("""select 1 from (select freq,signal_day,cutoff,count(*) k from pop group by all) a full join
        (select * from scope0 where year(signal_day)=?) b using(freq,signal_day,cutoff) where k is distinct from n limit 1""",[int(yr)]).fetchall(),'daily denominator')
    bound=dict(year=yr,script=sha(SCRIPT),roster=sha(Path(roster)),layout=pins[str(LAYOUT)],
         ids=pins[str(TICK)],stocks=pins[str(STOCK)],applied=0,returns_read=False)
    if not folder.exists():
        q("""create or replace temp table needed as with refs as (
           select distinct freq,signal_day,entry::date d from layout where year(signal_day)=?
           union select freq,signal_day,endpoint::date from layout where year(signal_day)=? and endpoint is not null)
           select distinct p.sid,d from pop p join refs using(freq,signal_day)""",[int(yr),int(yr)])
        q("""create or replace temp table bars as select i.sid,q.date::date d,count(*) n
           from quotes q join ids i using(ticker) where q.date between ? and ? group by all""",
          [yr+'-01-01',str(int(yr)+2)+'-01-31'])
        q("""create or replace temp table present as select a.sid,a.d,
            case when i.sid is null then 'NO_MASTER'
                 when a.d>?::date then 'AFTER_SNAPSHOT'
                 when b.n is null then 'ABSENT' when b.n<>1 then 'MULTIPLE'
                 else 'ONE_KEY' end state
            from needed a left join ids i using(sid) left join bars b using(sid,d)""",[read(STOCK)['last']])
        q("""create or replace temp table pairs as with all_keys as (
            select p.freq,p.signal_day,p.sid,w.horizon,w.reason,w.entry::date en,w.endpoint::date ex
            from pop p join layout w using(freq,signal_day,cutoff))
            select p.freq,p.signal_day,p.horizon,p.reason,a.state entry_key,
                if(p.ex is null,'NO_CALENDAR',b.state) exit_key,count(*) n
            from all_keys p left join present a on a.sid=p.sid and a.d=p.en
            left join present b on b.sid=p.sid and b.d=p.ex group by all""")
        check(q("""select sum(n),countif(entry_key is null or exit_key is null),
            count(distinct(freq,signal_day,horizon)) from pairs""").fetchall()==[
            (read(KEYS.parent/yr/'分区.json')['windows'],0,4*q('select count(distinct(freq,signal_day)) from pop').fetchall()[0][0])],'expanded')
        check(not q("""select 1 from (select freq,signal_day,horizon,sum(n) total from pairs group by all) a
             join scope0 b using(freq,signal_day) where a.total<>b.n limit 1""").fetchall(),'expanded denominator')
        with TemporaryDirectory(dir=OUT) as tmp:
            files=persist(db,Path(tmp),[('端点存在性','present','d,sid'),('逐期端点组合','pairs','freq,signal_day,horizon,entry_key,exit_key')])
            write(Path(tmp)/receipt.name,dict(bound,files=files))
            guard(OUT)
            Path(tmp).rename(folder)
    body=read(receipt)
    check(body==dict(bound,files=body['files']) and len(body['files'])==2,'partition')
    pin(pins,receipt,sha(receipt))
    for n,h in body['files'].items():
        pin(pins,folder/n,h)
    print(yr,sha(receipt)[:10],flush=True)
    return str(folder/'逐期端点组合.parquet')


def run():
    guard(OUT,6<<30)
    with external_output_lock(M/'V3.1标签.lock'),connect() as db:
        pins,roster=open_scope(db)
        shifts=expected(db)
        OUT.mkdir(exist_ok=True)
        files=[partition(db,y,roster[y],pins) for y in YEARS]
        db.read_parquet(files).create_view('pairs_all')
        q=db.execute
        stats=q("""select freq,horizon,sum(n),sum(if(entry_key='ONE_KEY' and exit_key='ONE_KEY',n,0)),
            sum(if(entry_key<>'ONE_KEY',n,0)),sum(if(exit_key='ABSENT',n,0)),
            sum(if(exit_key='AFTER_SNAPSHOT',n,0)),sum(if(exit_key='NO_CALENDAR',n,0)),
            sum(if(entry_key='ONE_KEY' and exit_key='ONE_KEY' and reason='IN_PERIOD',n,0))
            from pairs_all group by 1,2 order by 1,2""").fetchall()
        check(len(stats)==8 and sum(r[2] for r in stats)==30450756,'total')
        meta=dict(script=sha(SCRIPT),pins=pins,files={},step='04',shifts=shifts,formal=False,returns_read=False,
            applied=0,labels_released=0,columns=['freq','h','total','both_keys','entry_issue','exit_absent','after_snapshot','calendar_gap','both_in_period'],
            counts=[list(r) for r in stats],snapshot_last=read(STOCK)['last'],
            scope='只按永久编号与同版主档映射核对报价日期键是否唯一。无价格、成交量、收益或评分。缺记录不推定退市。未验证历史身份连续性、开盘可成交性、公司行动或权益。禁止进入特征。')
        if not REPORT.exists():
            write(REPORT,meta)
        check(read(REPORT)==meta,'receipt')
    register('04','观察端点键与缺口','PARTIAL',REPORT)
    print(REPORT,sha(REPORT),stats)


if __name__=='__main__':
    run()
