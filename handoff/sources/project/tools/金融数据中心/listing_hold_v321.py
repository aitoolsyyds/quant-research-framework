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
CODE=Path(__file__).resolve()
OUT=BEFORE.parent/('交易所纠偏-'+sha(CODE)[:12])
REPORT=OUT/'更新.json'
ID='SHARADAR:120563'
def inputs(db):
    pins,groups=prepare(db)
    for meta,h in [(VERIFY,'ea95c88488e306df5397a5c4e57eef582a24ae61ce86104d09c4de6ca83de783'),
      (PRIOR,'49ef238ca08d459c5203569b8cba563d1d12fea985bf9f05d8ec892b1a3c87b9'),
      (CLOCK,'b7f7bc7185f34013c94abaea19326a6f548cf3277c7a92bedf7bea304180e47e'),
      (H,'193f80f99501dcde259926dbedd02b40c99823c69443327222814954c06fdab8')]:bind(meta,h,pins)
    for meta in [BEFORE,PANEL]:bind(meta,read(VERIFY)['pins'][str(meta)],pins)
    for v in read(PRIOR)['forms'].values():
        check(all(v[k]==h for k,h in verify_doc(v['rel']).items()),'original')
    for k,h in read(PRIOR)['pins'].items():check(sha(Path(k))==h,k)
    for meta,yearfile,filename,view in [(CLOCK,CLOCK.parent/'2015/核对.json','日期证据.parquet','flags'),
         (H,BASE/'2015/核对.json','每日诊断.parquet','base_daily')]:
        bind(yearfile,read(meta)['parts']['2015'],pins)
        db.read_parquet(bind(yearfile.parent/filename,read(yearfile)['files'][filename],pins)).create_view(view)
    for label in ('每日','月末'):
        n='2015'+label+'.parquet'
        bind(PANEL.parent/n,read(PANEL)['files'][n],pins)
    db.read_parquet(bind(RANKS.parent/'月末全榜.parquet',read(RANKS)['files']['月末全榜.parquet'],pins)).create_view('ann')
    q=db.execute
    attach(db,'long',['2015'])
    check(q("""select count(*),count(b.m_rank),count(b.g_rank),count(a.g_rank),count(a.m_rank)
       from board b join ann a using(d,sid) where sid=?""",[ID]).fetchall()==[(11,0,0,0,0)],'monthly')
    q("create temp table review as select freq,d,sid,ticker_hint,cutoff,false scored from board where sid=?",[ID])
    attach(db,'short',['2015'])
    q("insert into review select freq,d,sid,ticker_hint,cutoff,up_rank is not null from board where sid=?",[ID])
    check(q("select count(*),countif(scored),countif(ticker_hint!='INOW' or cutoff<='2006-02-11'::timestamptz) from review").fetchall()==[(254,30,0)],'target')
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
         if(p.sid='SHARADAR:120563','VENUE_CONFLICT_20051220',p.hold_issue) issue from prev p left join deltas r using(d,sid)""")
    result=q("""select count(*),count(distinct d),count(distinct (d,sid)),count(up_rank),count(rise),countif(up_rank<=20 and (rise>20 or rise is null)),
       countif(down_rank<=20 and (fall>20 or fall is null)) from revised""").fetchall()[0]
    check(result[0]==result[2] and result[1]==30 and result[3]-result[4]==30 and result[5:]==(6,13),'impact')
    q("""copy (select *, 'VENUE_CONFLICT_20051220' status from review order by freq,d) to ? (format csv,header)""",[str(td/'保留原行.csv')])
    q('copy (select * from revised order by d,sid) to ? (format parquet,compression zstd)',[str(td/'重排全池.parquet')])
    q("""create temp view seats as select d,'up' variant,sid,ticker_hint,up_rank old_rank,rise new_rank,up_pct old_pct,rise_pct new_pct,new_n from revised
         union all select d,'down',sid,ticker_hint,down_rank,fall,down_pct,fall_pct,new_n from revised""")
    q("""copy (select * from seats where least(old_rank,new_rank)<=20 order by d,variant,new_rank nulls last,sid)
          to ? (format csv,header)""",[str(td/'前20旧新对照.csv')])
    q("""copy (select a.d,a.variant,a.ticker_hint old_symbol,a.sid old_id,a.old_rank,b.ticker_hint added,b.sid added_id,b.new_rank,a.new_n
          from seats a join seats b using(d,variant) where a.sid='SHARADAR:120563' and a.old_rank<=20 and b.old_rank>20 and b.new_rank<=20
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
    check(q("select count(*),countif(seats<>20) from after0").fetchall()==[(240,0)],'windows')
    q("""create or replace temp view w as select * from frozen anti join subset using(ver,signal_day,horizon,branch)
      union all select * from after0""")
    check(q('select count(*) from w').fetchall()==[(25296,)],'all windows')
    q("""copy (select * from marks where sid='SHARADAR:120563' or least(rise,fall)<=20 or least(up_rank,down_rank)<=20 order by d,sid,horizon)
      to ? (format parquet,compression zstd)""",[str(td/'受影响观察.parquet')])
    return q("""select branch,sum(scored),sum(missing),sum(top_missing),sum(zero_volume),sum(top_zero_volume)
         from w where horizon=1 and reason='IN_PERIOD' and freq='short' group by 1 order by 1""").fetchall()
def run(db,td):
    pins,groups=inputs(db)
    impact=revise(db,td,groups)
    summary=recalc(db,td)
    turnover=changes(db,groups,td)
    status=windows(db,td)
    note="""<header><b>V3.2.1　历史资格复核　/　C 级</b><h1>INOW 挂牌冲突影响 19 个席位</h1>
    <p>2005 年摘牌决定及 2006 年场外报价与供应商记录不一致。未能确认重新挂牌。2015 年原观察集保留，暂停该股 30 次评分，重排当日全部证券和观察窗口。其余日期沿用原版。本页未验证其他证券全部历史资格。</p>
    <a href="成员替换.csv">19 次名单替换</a>　<a href="前20旧新对照.csv">前 20 与旧排名</a>　<a href="保留原行.csv">受限行</a></header>"""
    html=render(turnover,status).replace('</style>','</style>'+note)
    (td/'历史五榜对照.html').write_text(html,encoding='utf-8')
    return dict(code=sha(CODE),pins=pins,files={p.name:sha(p) for p in sorted(td.iterdir())},impact=list(impact),main=list(map(list,summary)),
        grade='C',formal=False,returns_read=False,labels_released=0,scope='仅2015年INOW挂牌冲突。保留原应有键，前20、窗口、名单更替重算。旧版事件缺口仍须追查，隔离不计补齐。')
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
