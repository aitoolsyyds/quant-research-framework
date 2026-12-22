"""Isolate pre-existing exchange conflicts without dropping the original expected rows."""
from pathlib import Path
from tempfile import TemporaryDirectory
from itertools import groupby
from center import M,guard,external_output_lock,sha,read,write,check
from trial_v32 import task_check,record,bind,csvfile
from normalize import connect
from prior_listing_v321 import PROOF as PRIOR,verify_doc
from show_issuer_history_v321 import PANEL,BASE,H,attach
from history_members_v321 import prepare,changes,windows,render,REPORT as BEFORE,RANKS
from verify_history_members_v321 import VERIFY
from history_boards_v32 import ratio,twice,positions
from comparison_scope_v321 import METRICS,compare
from endpoint_queue_v321 import CLOCK
from primary_notice_map_v321 import REPORT as MAP
from terminal_docs_v32 import RAW
from verify_listing_hold_v321 import AUDIT as PAGE0,tab
from listing_hold_v321 import REPORT as LAST
from terminal_open_gate import REPORT as GATE
from event_history import tape
from verify_volume_venue_v321 import read_day
from show_issuer_history_v321 import RESULT
from history_members_v321 import CAL
from datetime import date
CODE=Path(__file__).resolve()
OUT=LAST.parent/('停牌核查-'+sha(CODE)[:12])
REPORT=OUT/'核实.json'
ID='SHARADAR:198795'
DOCS={
 'FREDQ':('724571/000135445719000517/freddelistreason.txt','fff0e23f68fe7061e6a199db9602c665b9e262d248b3f5cac4960d255d21d373','did not appeal','became final on September 18, 2019','October 21, 2019'),
 'PRKR':('1354457/000135445718000475/prkrdelistreason.txt','93a6a896a91b3af9f91404506b41eb4c25095899933142fbd3b7b80a91c1c8a5','would be suspended on August 17, 2018','did not request a review','November 26, 2018')}
def sources(db,pins,td):
    for p,h in [(PAGE0,'2f50b6788c9b72336c5646ab8ceab6e4dd87fc031690a5bdd076ae7a1980fcfc'),
      (LAST,read(PAGE0)['pins'][str(LAST)]),(MAP,'2468273b685204393f9b69f466bf0594b4e10350b0dec8ff06a61ba32ca6d30a'),
      (GATE,'5dc69484f574de9e2215d6668971254ddf09d9bda19ec98534a1bb3a7ee166e7')]:bind(p,h,pins)
    def src(m,n):return bind(m.parent/n,read(m)['files'][n],pins)
    for m in [MAP,PAGE0,LAST]:
        for n in read(m)['files']:src(m,n)
    for sym,(rel,h,*anchors) in DOCS.items():
        f=RAW/rel
        bind(f,h,pins)
        bind(f.with_suffix('.txt.json'),verify_doc(rel)['receipt'],pins)
        text=' '.join(f.read_text().split())
        check('EX-99.25' in text and all(s in text for s in anchors),sym)
    for k,h in read(GATE)['source'].items():
        if 'ECA2022-199.' in k:bind(Path(k),h,pins)
    check(db.execute("""select ticker,terminal_date,exchange_last,regular_open_allowed from read_parquet(?)
        where id=632671 and merger_notice='ECA2022-199' and adsh='0001104659-22-089067'""",
        [src(GATE,'常规开盘例外.parquet')]).fetchall()==[('RDBX','2022-08-11','2022-08-10',False)],'gate')
    leads=[r for r in tab(MAP.parent/'逐窗核实.csv') if r['核验重点'].startswith('优先')]
    focus={'FREDQ':('198795','0000724571','2019-10-10'),'PRKR':('197536','0000914139','2018-08-17'),'RDBX':('632671','0001820201','2022-08-11')}
    check({r['代码']:(r['永久编号'],r['CIK'],r['拟入场UTC'][:10]) for r in leads}==focus,'scope')
    lines=['代码 日期 设施 原始行 同码状态 原件 收件UTC'.split()]
    days=['2019-10-'+d for d in ['02','03','04','07','08','09','10','11']]
    for s,(_,_,day) in focus.items():
        for d in (days if s=='FREDQ' else [day]):
            for feed in ['FORF','CNMS']:
                ref,v=tape(d,feed,[0])
                f=Path(ref['source']['path'])
                a,hit=read_day(f,[s])
                bind(f,a[0],pins)
                bind(f.with_suffix('.json'),a[1],pins)
                check((s in v)==(s in hit)==(feed=='FORF' and s!='RDBX'),'feed')
                if s in hit:check(v[s]['positive'] and hit[s][0]==v[s]['line'] and hit[s][2]=='O','symbol')
                lines.append([s,d,feed,hit[s][0] if s in hit else '', '同码场外正量' if s in hit else '未见同码',ref['source']['url'],a[2]])
    csvfile(td/'报送对照.csv',lines)
    links={'PRKR':'https://ir.nasdaq.com/node/99646','FREDQ':'https://ir.nasdaq.com/news-releases/news-release-details/delisting-securities-freds-inc-biqi-international-holdings','RDBX':'https://www.nasdaqtrader.com/TraderNews.aspx?id=ECA2022-199'}
    dates={'PRKR':'2018-08-17','FREDQ':'2019-09-18','RDBX':'2022-08-11'}
    csvfile(td/'开盘限制.csv',['证券编号 代码 信号日 预定开盘UTC 停牌起始日期 原键 处理 申报 交易所公告 本地取件'.split()]+[
        [r['永久编号'],s,r['信号日'],r['拟入场UTC'],dates[s],r['起点键'],'不可作常规开盘，不替补或改日',r['定位申报'],links[s],
         'ECA 已核' if s=='RDBX' else '网页已核，归档 HTTP 403，另存 SEC 附件及报送'] for r in leads for s in [r['代码']]])
def inputs(db,td):
    pins,groups=prepare(db)
    sources(db,pins,td)
    for r in tab(PAGE0.parent/'短线逐日前20.csv'):
        groups['日线',r['方法'],r['日期']][int(r['名次'])]=r['永久ID']
    q=db.execute
    db.read_csv(str(LAST.parent/'逐窗核对.csv'),header=True).create_view('last0')
    q("create or replace temp view w as select * from last0")
    for p in [PANEL,H]:bind(p,read(RESULT)['pins'][str(p)],pins)
    bind(CLOCK,read(LAST)['pins'][str(CLOCK)],pins)
    bind(RESULT.parent/'patch.parquet',read(RESULT)['files']['patch.parquet'],pins)
    for meta,yfile,n,view in [(CLOCK,CLOCK.parent/'2019/核对.json','日期证据.parquet','flags'),(H,BASE/'2019/核对.json','每日诊断.parquet','base_daily')]:
        bind(yfile,read(meta)['parts']['2019'],pins)
        db.read_parquet(bind(yfile.parent/n,read(yfile)['files'][n],pins)).create_view(view)
    for label in ('每日','月末'):
        n='2019'+label+'.parquet'
        bind(PANEL.parent/n,read(PANEL)['files'][n],pins)
    db.read_parquet(bind(RANKS.parent/'月末全榜.parquet',read(RANKS)['files']['月末全榜.parquet'],pins)).create_view('ann')
    attach(db,'long',['2019'])
    check(q("""select count(*),count(b.m_rank),count(b.g_rank),count(a.g_rank),count(a.m_rank)
       from board b join ann a using(d,sid) where sid=? and d>='2019-09-18'""",[ID]).fetchall()==[(1,0,0,0,0)],'monthly')
    q("create temp table review as select freq,d,sid,ticker_hint,cutoff,false scored from board where sid=? and d>='2019-09-18'",[ID])
    attach(db,'short',['2019'])
    q("insert into review select freq,d,sid,ticker_hint,cutoff,up_rank is not null from board where sid=? and d>='2019-09-18'",[ID])
    check(q("select countif(scored),min(d) filter(where scored),max(d),countif(ticker_hint!='FREDQ') from review").fetchall()==[(6,'2019-10-02','2019-10-09',0)],'scope')
    return pins,groups
def revise(db,td,groups):
    q=db.execute
    q("""create temp table prev as select d,sid,ticker_hint,x,y,roc_raw,hold_issue,roc_gap,cutoff,up_rank,down_rank,up_pct,down_pct,up_count
       from board where d in (select d from review where scored)""")
    q("""create temp table deltas(d varchar,sid varchar,up2 int,rise int,fall int,n int)""")
    raw=q('select d,sid,x,y,up_rank from prev where up_rank is not null order by d,sid').fetchall()
    out=[]
    for d,seq in groupby(raw,lambda z:z[0]):
        valid={s:ratio(x,y) for _,s,x,y,_ in seq if s!=ID}
        scores=twice(valid)
        high=positions(scores)
        low=positions({s:-v for s,v in scores.items()})
        out.extend((d,s,v,high[s],low[s],len(valid)) for s,v in scores.items())
        for k,mapping in [('up',high),('down',low)]:
            groups['日线',k,d]={p:s for s,p in mapping.items() if p<=20}
    q('insert into deltas select '+','.join('unnest(?::'+t+'[])' for t in ['varchar','varchar','int','int','int','int']),[list(col) for col in zip(*out)])
    q("""create temp table revised as select p.*,r.rise,r.fall,p.up_count-1 new_n,
         50.0*r.up2/r.n rise_pct,50.0*(2*(r.n+1)-r.up2)/r.n fall_pct,
         if(p.sid='SHARADAR:198795','SUSPENDED_20190918',p.hold_issue) issue from prev p left join deltas r using(d,sid)""")
    result=q("""select count(*),count(distinct d),count(distinct (d,sid)),count(up_rank),count(rise),countif(up_rank<=20 and (rise>20 or rise is null)),
       countif(down_rank<=20 and (fall>20 or fall is null)) from revised""").fetchall()[0]
    check(result[0]==result[2] and result[1]==6 and result[3]-result[4]==6 and result[5:]==(2,2),'impact')
    q("""copy (select *, 'SUSPENDED_20190918' status from review order by freq,d) to ? (format csv,header)""",[str(td/'保留原行.csv')])
    q('copy (select * from revised order by d,sid) to ? (format parquet,compression zstd)',[str(td/'重排全池.parquet')])
    q("""create temp view seats as select d,'up' variant,sid,ticker_hint,up_rank old_rank,rise new_rank,up_pct old_pct,rise_pct new_pct,new_n from revised
         union all select d,'down',sid,ticker_hint,down_rank,fall,down_pct,fall_pct,new_n from revised""")
    q("""copy (select * from seats where least(old_rank,new_rank)<=20 order by d,variant,new_rank nulls last,sid)
          to ? (format csv,header)""",[str(td/'前20旧新对照.csv')])
    q("""copy (select a.d,a.variant,a.ticker_hint old_symbol,a.sid old_id,a.old_rank,b.ticker_hint added,b.sid added_id,b.new_rank,a.new_n
          from seats a join seats b using(d,variant) where a.sid='SHARADAR:198795' and a.old_rank<=20 and b.old_rank>20 and b.new_rank<=20
          order by a.d,a.variant) to ? (format csv,header)""",[str(td/'成员替换.csv')])
    return result
def recalc(db,td):
    q=db.execute
    q('create temp table frozen as select * from w')
    q("""create temp table marks as select r.*,c.signal_day,c.horizon,c.cohort,c.reason,c.entry::date start_d,c.endpoint::date stop_d,
       x.state entry_key,y.state exit_key,x.primary_zero zero1,y.primary_zero zero2,
       x.invalid_open bad1,y.invalid_open bad2,x.invalid_volume vbad1,y.invalid_volume vbad2,x.cmp cmp1,y.cmp cmp2,
       y.c2-x.c2 n_end_event from revised r join cal c on c.freq='short' and c.signal_day=r.d::date and c.cutoff=r.cutoff
       join flags x on x.sid=split_part(r.sid,':',2)::int and x.d=c.entry::date
       join flags y on x.sid=y.sid and y.d=c.endpoint::date where up_rank is not null""")
    check(q("select count(*)=4*(select count(up_rank) from revised) from marks").fetchall()==[(True,)],'evidence')
    q("""create temp view subset as select * from frozen where ver='日线' and signal_day in(select d::date from review where scored)""")
    for layer,fields in [('before0',['up_rank','down_rank']),('after0',['rise','fall'])]:
        parts=[]
        for b,k in zip(['up','down'],fields):
            sums=','.join(f'count(*) filter(where {formula}) {n},count(*) filter(where {k}<=20 and ({formula})) top_{n}' for n,formula in METRICS.items())
            parts.append(f"""select signal_day,horizon,'{b}' branch,count(*) scored,countif({k}<=20) seats,{sums}
                          from marks where {k} is not null group by all""")
        cols=','.join('a.'+n+',a.top_'+n for n in METRICS)
        q(f"""create temp table {layer} as select ver,freq,signal_day,horizon,reason,cohort,branch,start_d,stop_d,total,a.scored,a.seats,{cols}
            from subset join ({' union all '.join(parts)}) a using(signal_day,horizon,branch)""")
    compare(db,'before0','subset')
    check(q("select count(*),countif(seats<>20) from after0").fetchall()==[(48,0)],'windows')
    q("""create or replace temp view w as select * from frozen anti join subset using(ver,signal_day,horizon,branch)
      union all select * from after0""")
    check(q('select count(*) from w').fetchall()==[(25296,)],'all windows')
    q("""copy (select * from marks where sid='SHARADAR:198795' or least(rise,fall)<=20 or least(up_rank,down_rank)<=20 order by d,sid,horizon)
      to ? (format parquet,compression zstd)""",[str(td/'受影响观察.parquet')])
    return q("""select branch,sum(scored),sum(missing),sum(top_missing),sum(zero_volume),sum(top_zero_volume)
         from w where horizon=1 and reason='IN_PERIOD' and freq='short' group by 1 order by 1""").fetchall()
def run(db,td):
    pins,groups=inputs(db,td)
    impact=revise(db,td,groups)
    summary=recalc(db,td)
    turnover=changes(db,groups,td)
    status=windows(db,td)
    note="""<header><b>V3.2.1　历史资格复核　/　C 级</b><h1>FREDQ 停牌涉及 4 个席位</h1>
    <p>沿用 INOW 隔离结果。FREDQ 自 2019 年 9 月 18 日暂停 Nasdaq 交易，10 月六次原评分保留在旧版。本次按事后证据重排，不能视为信号日已得知全部事实。PRKR 与 RDBX 只标记入场限制，不事后换股。</p>
    <a href="成员替换.csv">4 次名单替换</a>　<a href="前20旧新对照.csv">前 20 与旧排名</a>　<a href="保留原行.csv">受限行</a></header>"""
    html=render(turnover,status).replace('</style>','</style>'+note)
    (td/'历史五榜对照.html').write_text(html,encoding='utf-8')
    return dict(code=sha(CODE),pins=pins,files={p.name:sha(p) for p in sorted(td.iterdir())},impact=list(impact),main=list(map(list,summary)),
        grade='C',formal=False,returns_read=False,labels_released=0,scope='承接 INOW，另隔离 FREDQ 六日。仅诊断，禁止覆盖信号时点。保留原应有键，前20、窗口、名单更替重算。旧版事件缺口仍须追查，隔离不计补齐。')
if __name__=='__main__':
    guard(OUT,5<<30)
    with external_output_lock(M/'V3.2.lock'),connect() as db,TemporaryDirectory(dir=OUT.parent) as tmp:
        td=Path(tmp)
        data=run(db,td)
        write(td/REPORT.name,data)
        if not OUT.exists():td.rename(OUT)
        check(read(REPORT)==data and all(sha(OUT/n)==h for n,h in data['files'].items()),'publication')
        record('05',REPORT)
        print(REPORT,sha(REPORT),data['impact'],data['main'])
