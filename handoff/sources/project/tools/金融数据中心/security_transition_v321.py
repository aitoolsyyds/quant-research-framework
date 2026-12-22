"""Retrospective corporate identity quarantine. Keep frozen boards and all affected keys."""
from pathlib import Path
from fractions import Fraction
from datetime import date
from collections import defaultdict,Counter
from tempfile import TemporaryDirectory
import csv,gzip
from center import O,M,guard,check,sha,write,read,external_output_lock
from normalize import connect
from trial_v32 import TARGET,task_check,bind,csvfile,record,clock
from verify_trial_v32 import rows
from trial_risk_v32 import frame,CAL
from second_trial_v321 import SRC,REPORT as R2,RISK
from watch_actions_dec16 import records
from exchange_status_v32 import history
from filing_history import clean
from history_boards_v32 import BASE,positions,twice,ratio
from verify_label_boards_v32 import H
from comparison_scope_v321 import CAL as SCHEDULE

CODE=Path(__file__).resolve()
OUT=BASE/('同码换券-'+sha(CODE)[:12])
REPORT=OUT/'隔离与关联.json'
DIRECTORY=O/'01_原始数据源/交易所官方数据'
ALERTS={'2024-591':'83ecc222966eb4bec2d23b1588e5c758e0ea7280dbf3376c05b8bcb8f555f6d2',
        '2025-662':'77b3743eadbc973b96ad671b05fd252ddab3837ade401386136b457a0380c9f6',
        '2026-726':'34f81d7a0caeaf6c4adf871c9d0c087f009064d35913166b8bea11a7e237343f'}
SWAPS={'TTGT':('2024-12-03','195105','87874R100','87874R308','2024-591'),
       'LLYVA':('2025-12-16','640301','531229748','530909100','2025-662'),
       'LLYVK':('2025-12-16','640300','531229722','530909308','2025-662'),
       'XRPN':('2026-10-12','644475','G0R38G104','299946103','2026-726')}


def alert(k,h,pins):
    p=DIRECTORY/('ECA'+k+'.html')
    bind(p,h,pins)
    m=p.with_suffix('.json')
    bind(m,sha(m),pins)
    info=read(m)
    check(info['path']==str(p) and info['sha256']==h and info['url']=='https://www.nasdaqtrader.com/TraderNews.aspx?id=ECA'+k,'notice')
    return clean(p.read_text(encoding='utf-8-sig')),info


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
        for year in ('2023','2024','2025'):
            p=BASE/year/'核对.json'
            bind(p,read(H)['parts'][year],pins)
            check(not read(p)['returns_read'],'scope')
            paths.append(bind(p.parent/name,read(p)['files'][name],pins))
        db.read_parquet(paths).create_view(key)
    pages,events,_=history()
    same={(t,d) for t,z in events.items() for d in {x[0] for x in z if x[1]=='Issue Suspensions'}&
          {x[0] for x in z if x[1]=='Security Additions'}}
    raw=read(SRC/'收件.json')['pages']['tickers']
    tick=Path(raw['path'])
    bind(tick,raw['sha256'],pins)
    names={r['ticker']:r for r in records(tick) if r['table']=='stocks'}
    hist={t for t, in db.execute("select distinct ticker_hint from dy where d>='2024-01-01' union select distinct ticker_hint from mo where d>='2024-01-01'").fetchall()}
    long,doc,_,pool=frame('long',pins)
    _,_,_,short=frame('short',pins)
    found={(t,d) for t,d in same if (t in hist and d<'2026') or t in pool or t in short}
    check(found=={(k,v[0]) for k,v in SWAPS.items()},'unreviewed transition '+str(found))
    table=['代码 永久编号 市场生效日 原CUSIP 新CUSIP 交易所公告 补证收件UTC 暂停记录 新增记录'.split()]
    for t,(day,s,old,new,k) in SWAPS.items():
        text,ref=alert(k,ALERTS[k],pins)
        check(names[t]['permaticker']==s and {old,new}<=set(names[t]['cusips'].split()),'source ID')
        date0=date.fromisoformat(day).strftime('%B %-d, %Y')
        for cusip in (old,new):
            i=text.index(cusip)
            check('Symbol: '+t in text[i:i+50],'instrument')
        check(date0 in text and (t!='TTGT' or '$11.6955' in text),'terms')
        cols=[]
        for kind in ('Issue Suspensions','Security Additions'):
            (f,n),=[(r[-2],r[-1]) for r in events[t] if r[:2]==(day,kind)]
            cols.append(f+' #'+str(n))
        table.append([t,'SHARADAR:'+s,day,old,new,ref['url'],ref['at'],*cols])
    return table,long,doc,pool,pages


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
    check(totals==[('long',14,14,13),('short',30,25,20)],'impact '+str(totals))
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


def rerank(db,windows):
    tables={}
    summary=[]
    leaders=[]
    for freq,branch,view,gap,key,side in [('long','动量','mo','mom_gap','m',1),
            ('short','追涨','dy','roc_gap','up',1),('short','反转','dy','roc_gap','down',-1)]:
        block=defaultdict(set)
        for f,d,s,*_ in windows:
            if freq==f:block[d].add(s)
        # Preserve every unscored row, recompute only dates with an actual score change.
        data=['日期 永久编号 主档代码 原名次 隔离后名次 原百分位 隔离后百分位 初筛数 原评分数 新评分数 原缺口 本次隔离'.split()]
        for d,banned in sorted(block.items()):
            items=db.execute(f"""select sid,ticker_hint,x,y,{gap},{key}_pos,{key}_score
                from {view} where d=? order by sid""",[d]).fetchall()
            vals={s:side*ratio(x,y) for s,t,x,y,gap0,*_ in items if gap0 is None}
            if not banned.intersection(vals):continue
            full=positions(vals)
            new={s:x for s,x in vals.items() if s not in banned}
            revised=positions(new)
            metrics=twice(new)
            oldpts=twice(vals)
            before=[];after=[]
            for s,t,x,y,reason,pos,score in items:
                check(full.get(s)==pos and (not pos or abs(score-50*oldpts[s]/len(vals))<1e-9),'baseline')
                alt=revised.get(s)
                pct=50*metrics[s]/len(new) if alt else None
                data.append([d,s,t,pos,alt,score,pct,len(items),len(vals),len(new),reason,'同码换券' if s in banned else ''])
                if pos and pos<=20:before.append((pos,t,s))
                if alt and alt<=20:after.append((alt,t,s))
            check(len(before)==len(after)==20,'top')
            for a,b in zip(sorted(before),sorted(after)):
                if a!=b:leaders.append([d,branch,a[0],a[1],a[2],b[1],b[2]])
            summary.append([freq,branch,d,len(items),len(vals),len(new),sum(revised[s]!=full[s] for s in new),len(set(before)-set(after))])
        tables[branch+'全截面.csv']=data
    return tables,summary,leaders


def main():
    task_check()
    guard(OUT,4<<30)
    pins={}
    with connect() as db:
        db.execute("set timezone='UTC'")
        evidence0,_,_,_,pages=evidence(db,pins)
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
        proof=dict(code=sha(CODE),pins=pins,pages=pages,files={k:sha(tmp/k) for k in tables},summary=list(map(list,totals)),
           top_changes=len(leaders),review=len(holds),branches=len(summary),windows=len(dates),grade='C',returns_read=False,
           formal=False,scope='2024–2025 交易所同日同码暂停及新增交集，加两期试排。生效日后独立隔离跨券信号。此前信号按当时原样保留，入场和持有跨界另核，未读收益。毛利与同池在本次受影响键无评分，保持原版。')
        write(tmp/REPORT.name,proof)
        if not OUT.exists():tmp.rename(OUT)
        check(read(REPORT)==proof and all(sha(OUT/k)==h for k,h in proof['files'].items()),'readback')
        record('05',REPORT)
        print(REPORT,sha(REPORT),totals,len(holds),len(summary),leaders)


if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):main()
