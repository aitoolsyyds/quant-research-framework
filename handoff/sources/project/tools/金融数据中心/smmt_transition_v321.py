"""Check SMMT ADS exchange against the original filing identifiers, isolate crossing windows."""
from security_transition_v321 import (Path,sha,BASE,alert,bind,H,SCHEDULE,R2,SRC,read,check,records,
    task_check,guard,connect,rerank,TemporaryDirectory,csvfile,write,record,M,external_output_lock)

CODE=Path(__file__).resolve()
OUT=BASE/('存托股转换-'+sha(CODE)[:12])
REPORT=OUT/'隔离与关联.json'
SWAPS={'SMMT':('2020-09-21','167036')}

def evidence(db,pins):
    bind(H,'193f80f99501dcde259926dbedd02b40c99823c69443327222814954c06fdab8',pins)
    bind(SCHEDULE,'9a802baa23d58fbb904432dc20cc2f78f6d9013d728ee3f139c2a7dc429867ab',pins)
    bind(R2,'3ba29298d3ef4866cdcc3b3a806ad56a146611782da9f305e6420e4dcc5a928d',pins)
    bind(SRC/'收件.json','d755fc85cf382b0c029d526382335aa362f1bed3f854ed24c5e4ac8d07f2de27',pins)
    check(all(not read(f)['returns_read'] for f in (H,SCHEDULE,R2)) and not read(SCHEDULE)['labels_released'],'sealed')
    name='观察起止时间.parquet'
    db.read_parquet(bind(SCHEDULE.parent/name,read(SCHEDULE)['files'][name],pins)).create_view('schedule')
    check(db.execute('select count(*),countif(opened) from schedule').fetchall()==[(11592,0)],'labels')
    for name,key in [('月末诊断.parquet','mo'),('每日诊断.parquet','dy')]:
        paths=[]
        for year in ('2019','2020','2021'):
            p=BASE/year/'核对.json'
            bind(p,read(H)['parts'][year],pins)
            check(not read(p)['returns_read'],'scope')
            paths.append(bind(p.parent/name,read(p)['files'][name],pins))
        db.read_parquet(paths).create_view(key)
    raw=read(SRC/'收件.json')['pages']['tickers']
    tick=Path(raw['path'])
    bind(tick,raw['sha256'],pins)
    row,=[r for r in records(tick) if r['table']=='stocks' and r['ticker']=='SMMT']
    text,ref=alert('2020-166','542035e3e0b5e84cef2ddb09bba3d54bf0ea977aa46279c00591a2ea0c1bbb0a',pins)
    check(row['permaticker']=='167036' and {'86627R102','86627T108'}<=set(row['cusips'].split()),'identity')
    check('Current CUSIP: 86627R102 New CUSIP: 86627T108 Symbol: SMMT Ratio of Exchange: One (1) share of Common Stock for each ADS held. Marketplace Effective Date: Monday, September 21, 2020' in text,'effective exchange')
    return ['代码 永久编号 市场生效日 原CUSIP 新CUSIP 交易所公告 补证收件UTC 解释'.split(),
            ['SMMT','SHARADAR:167036','2020-09-21','86627R102','86627T108',ref['url'],ref['at'],'每份存托股换一普通股，隔离跨类别窗口']]


def historical(db,pins):
    q=db.execute
    q('create temp table swaps(ticker_hint varchar,sid varchar,boundary varchar)')
    db.executemany('insert into swaps values(?,?,?)',[(t,'SHARADAR:'+v[1],v[0]) for t,v in SWAPS.items()])
    q("""create temp table marks as with monthly as
         (select distinct signal_day::varchar d from schedule where freq='long'),
         first_day as (select d,lag(d,12) over(order by d) lag_day from monthly)
         select freq,d,sid,ticker_hint,boundary,lag_day,m_pos old1,null::int old2,mom_gap gap0
         from mo join first_day using(d) join swaps using(sid,ticker_hint)
         where lag_day<boundary and d>=boundary
         union all select freq,d,sid,ticker_hint,boundary,lag_day,up_pos,down_pos,roc_gap
         from dy join swaps using(sid,ticker_hint) where lag_day<boundary and d>=boundary""")
    totals=q('select freq,count(*),count(old1),count(distinct d) from marks group by freq order by freq').fetchall()
    check(totals==[('long',12,1,12),('short',10,6,10)],'impact '+str(totals))
    check(not q("""select 1 from marks join mo using(sid,d) where g_pos is not null or eq_pos is not null""").fetchall(),'paired dependence changed')
    windows=q("""select freq,d,sid,ticker_hint,boundary,lag_day,old1,old2,gap0 from marks order by freq,d,sid""").fetchall()
    dates=q("""select m.freq,d,sid,ticker_hint,boundary,horizon,cohort,entry,endpoint,reason,old1,old2
            from marks m join schedule a on m.freq=a.freq and m.d=a.signal_day::varchar
            order by m.freq,d,sid,horizon""").fetchall()
    check(len(dates)==4*len(windows),'calendar')
    holds=q("""with items as (select freq,sid,ticker_hint,d,m_pos pos1,null::int pos2 from mo
            union all select freq,sid,ticker_hint,d,up_pos,down_pos from dy)
            select i.freq,i.d,i.sid,i.ticker_hint,boundary,horizon,entry,endpoint,reason,pos1,pos2,
            case when entry::date>=boundary::date then '信号至入场' else '持有期' end
            from items i join swaps using(sid,ticker_hint) join schedule a on i.freq=a.freq and i.d=a.signal_day::varchar
            where i.d<boundary and endpoint::date>=boundary::date and boundary<'2026'
            order by i.freq,d,sid,horizon""").fetchall()
    return windows,dates,holds,totals


def main():
    task_check()
    guard(OUT,4<<30)
    pins={}
    with connect() as db:
        db.execute("set timezone='UTC'")
        evidence0=evidence(db,pins)
        windows,dates,holds,totals=historical(db,pins)
        tables,summary,leaders=rerank(db,windows)
    tables.update({'证券切换.csv':evidence0,
       '信号隔离.csv':['频率 信号日 永久编号 主档代码 生效日 起点 原动量或追涨 原反转 已有缺口'.split(),*windows],
       '信号关联观察期.csv':['频率 信号日 永久编号 主档代码 生效日 期限 分段 入场UTC 终点UTC 边界 原动量或追涨 原反转'.split(),*dates],
       '持有与入场换券待核.csv':['频率 信号日 永久编号 主档代码 生效日 期限 入场UTC 终点UTC 边界 原动量或追涨 原反转 位置'.split(),*holds],
       '逐期影响.csv':['频率 分支 日期 初筛数 原评分数 新评分数 其他名次改变 前20名次改变'.split(),*summary],
       '前20变动.csv':['日期 分支 名次 原代码 原编号 隔离后代码 隔离后编号'.split(),*leaders]})
    with TemporaryDirectory(dir=BASE) as td:
        tmp=Path(td)/'out'
        tmp.mkdir()
        for k,table in tables.items():csvfile(tmp/k,table)
        proof=dict(code=sha(CODE),pins=pins,pages=1,files={k:sha(tmp/k) for k in tables},summary=list(map(list,totals)),
           top_changes=len(leaders),review=len(holds),branches=len(summary),windows=len(dates),grade='C',returns_read=False,
           formal=False,scope='SMMT 存托股转换，2019–2021 年。生效日后独立隔离跨券信号。此前信号按当时原样保留，入场和持有跨界另核，未读收益。毛利与同池在本次受影响键无评分，保持原版。')
        write(tmp/REPORT.name,proof)
        if not OUT.exists():tmp.rename(OUT)
        check(read(REPORT)==proof and all(sha(OUT/k)==h for k,h in proof['files'].items()),'readback')
        record('05',REPORT)
        print(REPORT,sha(REPORT),totals,len(holds),len(summary),leaders)


if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):main()
