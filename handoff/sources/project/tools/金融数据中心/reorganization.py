"""Rank split events for filing review. No automatic adjustment."""
from center import O,M,guard,read,write,check,sha,now,external_output_lock
from normalize import connect
from quality import Q
from pathlib import Path

def screen():
    ref=read(O/'05_检索与数据接口/候选目录.json')
    check(sha(Path(ref['path']))==ref['sha256'],'catalog')
    p=Q/'split_review.parquet'
    guard(p)
    with connect() as d:
        q=d.execute
        q(f"""attach '{ref['path']}' as src (read_only)""")
        q("""create temp table screen as with splits as (
             select ticker,date,action,value from src.candidate.actions where action in ('split','adrratiosplit')),
             signals as (select ticker,date,action,contraticker,contraname from src.candidate.actions where
             action in ('bankruptcyliquidation','mergerfrom','mergerto','spacmerger','acquisitionby','acquisitionstock')
             or action='tickerchangeto' and ends_with(contraticker,'Q')
             or action='exchangeto' and contraname='OTC')
             select s.*,try_cast(s.value as decimal(30,15))<=0.01 extreme_ratio,
             count(e.action) event_count,
             string_agg(e.date||'/'||e.action||'/'||coalesce(e.contraticker,'')||'/'||coalesce(e.contraname,''),'|' order by e.date,e.action,e.contraticker,e.contraname) evidence,
             'UNVERIFIED' quality
             from splits s left join signals e on e.ticker=s.ticker
             and cast(e.date as date) between cast(s.date as date)-365 and cast(s.date as date)+30 group by all""")
        n=q("select count(*) from src.candidate.actions where action in ('split','adrratiosplit')").fetchone()[0]
        check(q('select count(*) from screen').fetchone()[0]==n,'lost events')
        check(q("select event_count from screen where ticker='KEGX' and date='2016-12-16'").fetchone()[0]>=2,'anchor')
        tmp=p.with_suffix('.part')
        q(f"copy (select * from screen order by ticker,date,action) to '{tmp}' (format parquet)")
        counts=q(f"""select count(*),countif(extreme_ratio),countif(event_count>0),countif(extreme_ratio and event_count>0),countif(extreme_ratio is null) from read_parquet('{tmp}')""").fetchone()
        check(counts[0]==n,'readback')
        tmp.replace(p)
    write(Q/'Q08_reorganization.json',dict(catalog=ref['sha256'],at=now(),status='PARTIAL',file=str(p),sha256=sha(p),total=n,small_ratio=counts[1],nearby_actions=counts[2],both=counts[3],unknown_ratio=counts[4],rule='Prioritize review only. Ratio <= 0.01 and corporate signals within [-365,+30] calendar days. Q suffix alone cannot prove bankruptcy. Never use future evidence for signals.'))
    print(counts)
if __name__=='__main__':
    guard()
    with external_output_lock(M/'核验.lock'):screen()
