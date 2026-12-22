"""04: map sealed endpoint exceptions to all ranking windows. Never feed them back to stock selection."""
from pathlib import Path
from tempfile import TemporaryDirectory
from center import M,check,guard,read,write,sha,external_output_lock
from trial_v32 import record,bind,task_check,csvfile
from normalize import connect
from label_evidence_v32 import REPORT as CLOCK
from comparison_scope_v321 import CAL
from history_members_v321 import RESULT,RANKS,REPORT as HISTORY
from verify_history_members_v321 import VERIFY,PANEL
CODE=Path(__file__).resolve()
ROOT=CLOCK.parent/('端点合并-'+sha(CODE)[:12])
REPORT=ROOT/'核验范围.json'
def source(meta,name,pins):
    return bind(meta.parent/name,read(meta)['files'][name],pins)
def setup(db):
    task_check()
    pins={}
    for p,h in [(HISTORY,'4d7001d09fb17d12aa32c9a5b0284e4ca2e30521b3a6e96c9d7ce46f28d79849'),
        (VERIFY,'ea95c88488e306df5397a5c4e57eef582a24ae61ce86104d09c4de6ca83de783'),
        (CLOCK,'b7f7bc7185f34013c94abaea19326a6f548cf3277c7a92bedf7bea304180e47e')]:bind(p,h,pins)
    for p in [RESULT,RANKS,CAL]:bind(p,read(HISTORY)['pins'][str(p)],pins)
    bind(PANEL,read(VERIFY)['pins'][str(PANEL)],pins)
    check(not read(HISTORY)['authority_to_open'] and not read(CLOCK)['returns_read'],'sealed')
    db.execute("set timezone='America/New_York'")
    for m,n,a in [(CAL,'观察起止时间.parquet','cal'),(RESULT,'patch.parquet','patch'),(RANKS,'月末全榜.parquet','ary')]:
        db.read_parquet(source(m,n,pins)).create_view(a)
    db.execute("create temp table expected as select * from read_csv_auto(?,header=true)",[source(HISTORY,'逐窗核对.csv',pins)])
    return pins

def yearly(db,y,td,pins):
    q=db.execute
    f=CLOCK.parent/y/'核对.json'
    bind(f,read(CLOCK)['parts'][y],pins)
    for p,n,v in [(f,'日期证据','flags'),(PANEL,y+'月末','monthly'),(PANEL,y+'每日','daily')]:
        db.read_parquet(source(p,n+'.parquet',pins)).create_view(v,replace=True)
    q(f"""create or replace temp table scores as
       with p as (select * from patch where left(d,4)='{y}'), combined as (
       select 'long' freq,d,sid,cm_rank r1,cg_rank r2,eq_rank r3 from monthly where d not in(select d from p where freq='long')
       union all select 'short',d,sid,up_rank,down_rank,null from daily where d not in(select d from p where freq='short')
       union all select freq,d,sid,coalesce(cm_rank,up_rank),coalesce(cg_rank,down_rank),eq_rank from p)
       select if(freq='long','原年季混合','日线') ver,freq,d::date signal_day,split_part(sid,':',2)::int sid,r1,r2,r3
          from combined where r1 is not null
       union all select '年报直核','long',d::date,split_part(sid,':',2)::int,cm_rank,cg_rank,eq_rank from ary
          where left(d,4)='{y}' and eq_rank is not null""")
    check(not q("select 1 from scores group by ver,signal_day,sid having count(*)<>1 limit 1").fetchall(),'score keys')
    q("""create or replace temp table observations as
      select s.*,horizon,cohort,reason,entry::date t1,endpoint::date t2,x.state k1,coalesce(y.state,'NO_CALENDAR') k2,
        x.primary_zero z1,y.primary_zero z2,x.invalid_open o1,y.invalid_open o2,x.invalid_volume v1,y.invalid_volume v2,
        x.cmp p1,y.cmp p2,y.c2-x.c2 end_events
      from scores s join cal c using(freq,signal_day)
      join flags x on x.sid=s.sid and x.d=entry::date
      left join flags y on y.sid=s.sid and y.d=endpoint::date
      where c.opened=false""")
    n,bad=q("""select count(*),countif((k2='NO_CALENDAR')<>(t2 is null)) from observations""").fetchall()[0]
    check(not bad and n==4*q('select count(*) from scores').fetchall()[0][0],'keys')
    fields={'missing':"k1!='ONE_KEY' or k2!='ONE_KEY'",'zero_volume':'z1 or z2','bad_open':'o1 or o2','bad_volume':'v1 or v2',
       'large_diff':'p1=3 or p2=3','has_end_event':'end_events>0','two_refs':'p1 between 1 and 3 and p2 between 1 and 3'}
    criteria=' or '.join('('+s+')' for k,s in fields.items() if k!='two_refs')+' or p1=0 or p2=0'
    checks=[]
    for i in (1,2,3):
        label=["if(freq='long','cm','up')","if(freq='long','cg','down')","'eq'"][i-1]
        stats=','.join(f'count(*) filter(where {s}) {k},count(*) filter(where r{i}<=20 and ({s})) top_{k}' for k,s in fields.items())
        checks.append(f"""select ver,signal_day,horizon,{label} branch,count(*) scored,countif(r{i}<=20) seats,
              {stats} from observations where r{i} is not null group by all""")
    q('create or replace temp table recount as '+' union all '.join(checks))
    cols=','.join(v[0] for v in q('describe recount').fetchall())
    q(f"create or replace temp table reference as select {cols} from expected where year(signal_day)={y}")
    for x,z in [('reference','recount'),('recount','reference')]:
        check(not q(f'select * from {x} except all select * from {z} limit 1').fetchall(),'count '+y)
    q(f"""copy (select * from observations where {criteria} order by ver,signal_day,horizon,sid)
       to ? (format parquet,compression zstd)""",[str(td/'links.parquet')])
    return n
def build(db):
    guard(ROOT,6<<30)
    ROOT.mkdir(exist_ok=True)
    pins=setup(db)
    prior=CLOCK.parent/'端点合并-724039ca711c'
    previous='724039ca711c98ea725381eff050df67fcaaa7ac716b6151051e13c386c2fcad'
    parts={}
    total=0
    for y,d in sorted(read(CLOCK)['parts'].items()):
        target=ROOT/y
        reuse=y<'2025' and (prior/y/'回执.json').is_file()
        if reuse:target=prior/y
        meta=target/'回执.json'
        if not target.exists():
            guard(target,6<<30)
            with TemporaryDirectory(dir=ROOT) as temp:
                td=Path(temp)
                annual={}
                n=yearly(db,y,td,annual)
                write(td/meta.name,dict(inputs=pins,pins=annual,code=sha(CODE),windows=n,links=sha(td/'links.parquet'),returns_read=False))
                td.rename(target)
        info=read(meta)
        check(info['inputs']==pins and info['code']==(previous if reuse else sha(CODE)) and not info['returns_read'] and all(sha(Path(k))==h for k,h in info['pins'].items())
          and info['links']==sha(target/'links.parquet'),'year')
        parts[y]=dict(path=str(meta),digest=sha(meta))
        total+=info['windows']
        print(y,total,flush=True)
    return total,pins,parts
def summarize(db,total,pins,parts):
    db.read_parquet([str(Path(ref['path']).parent/'links.parquet') for ref in parts.values()]).create_view('issues')
    q=db.execute
    q("""create temp table points as """+' union all '.join(f"""select ver,signal_day,horizon,cohort,reason,sid,least(r1,r2,r3)<=20 seat,
      '{side}' location,t{i} d,k{i} state,z{i} is_zero,o{i} invalid_open,v{i} invalid_volume,p{i} cmp
      from issues where t{i} is not null and (k{i}<>'ONE_KEY' or z{i} or o{i} or v{i} or p{i} in(0,3))""" for i,side in [(1,'entry'),(2,'exit')]))
    check(not q("""select sid,d from points group by sid,d having count(distinct(state,is_zero,invalid_open,invalid_volume,cmp))>1 limit 1""").fetchall(),'endpoint conflict')
    dest=ROOT/'汇总'
    with TemporaryDirectory(dir=ROOT) as tmp:
        td=Path(tmp)
        q("""copy (select sid,d,state,is_zero,invalid_open,invalid_volume,cmp,
          count(*) links,countif(location='entry') entry_links,countif(location='exit') exit_links,
          countif(seat) seat_links,countif(seat and horizon=1 and reason='IN_PERIOD') main_seat_links,
          countif(horizon=1 and reason='IN_PERIOD') main_links,
          min(signal_day) first_signal,max(signal_day) last_signal
          from points group by all order by main_seat_links desc,seat_links desc,main_links desc,sid,d)
          to ? (format parquet,compression zstd)""",[str(td/'逐日问题.parquet')])
        db.read_parquet(str(td/'逐日问题.parquet')).create_view('queue')
        q("""copy (select * from queue where main_seat_links>0 order by main_seat_links desc,seat_links desc,sid,d)
          to ? (format csv,header)""",[str(td/'优先核查.csv')])
        summary=q("""select ver,count(*),countif(k1!='ONE_KEY' or k2!='ONE_KEY'),countif(k1!='ONE_KEY'),
            countif(k2!='ONE_KEY'),countif(k2!='ONE_KEY' and end_events>0),countif(z1 or z2),countif(p1=3 or p2=3),
            countif(k1!='ONE_KEY' or k2!='ONE_KEY' or z1 or z2),countif(end_events>0)
            from issues where reason='IN_PERIOD' and horizon=1 group by ver order by 1""").fetchall()
        csvfile(td/'主期限.csv',[['版本','涉及记录','缺键','起点缺键','终点缺键','终点缺键且有终止提示','至少一端零量','至少一端开盘参照差异超过1%','缺键或零量','终止提示'],*summary])
        counts=q("""select count(*),sum(links),countif(main_seat_links>0),countif(main_seat_links>0 and state<>'ONE_KEY'),
            countif(main_seat_links>0 and is_zero),countif(main_seat_links>0 and cmp=3)
            from queue""").fetchall()[0]
        hashes={p.name:sha(p) for p in td.iterdir()}
        if not dest.exists():td.rename(dest)
        check(all(sha(dest/k)==v for k,v in hashes.items()),'readback')
    data=dict(code=sha(CODE),pins=pins,parts=parts,examined=total,unique_points=counts[0],links=counts[1],main_top=counts[2],
       main_top_missing=counts[3],main_top_zero=counts[4],main_top_large=counts[5],files=hashes,summary=[list(s) for s in summary],
       scope='04 证据索引。sid 为供应商永久编号数字部分。按证券及日期合并。entry/exit 为观察起止。缺日历另列，终止线索不等于已结算。两版长线分开。仅为查证排序，不按后验结果改名单。',formal=False,returns_read=False,labels_released=0)
    if not REPORT.exists():write(REPORT,data)
    check(read(REPORT)==data,'receipt')
    record('04',REPORT)
    print(REPORT,sha(REPORT),counts,summary)
if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'),connect() as db:summarize(db,*build(db))
