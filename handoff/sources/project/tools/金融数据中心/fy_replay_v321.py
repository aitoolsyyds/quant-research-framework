"""05 + 04. Matched FY/filing diagnostic. All months, positions, and observation keys, sealed."""
from fy_priority_v321 import *
from fy_priority_v321 import OUT as PRIOR,REPORT as PLAN
from fy_fsds_v321 import REPORT as PKG,OUT as FS
from rank_direct_ary_v321 import calendars,setup
from outcome_scope_v321 import REPORT as OLD,CHANGE,GATE
from verify_trial_v32 import rows
from decimal import Decimal as D
CODE=Path(__file__).resolve()
OUT=PRIOR/('历史年度复排-'+sha(CODE)[:12])
REPORT=OUT/'长线核对.json'
def inputs(db):
    pins=prep(db)
    pins.update(setup(db))
    bind(PLAN,'407d85ce5f0a7807e15ec2930b47a6c92c5139fc815439c01f8f964202869eef',pins)
    bind(PKG,'566db93f3d41848e1c536beb24ca6c7d08444934f5632c1732d430e2f2c81265',pins)
    bind(OLD,'e90824581b19a4a2e4df361bcf7b50034626a494473386802ed1aba8c09c1735',pins)
    for p in (CHANGE,GATE):
        bind(p,read(OLD)['pins'][str(p)],pins)
    def item(p,n):return bind(p.parent/n,read(p)['files'][n],pins)
    db.read_csv(item(PKG,'季包逐份.csv'),header=True,all_varchar=True).create_view('sec')
    db.read_parquet(item(OLD,'逐期资格检查.parquet')).create_view('last0')
    db.read_csv(item(CHANGE,'开盘限制.csv'),all_varchar=True).create_view('holds')
    db.read_parquet(item(GATE,'常规开盘例外.parquet')).create_view('terminal')
    q=db.execute
    q("""create temp table stops as select 证券编号::int sid,预定开盘UTC[:10]::date dt from holds
        union select id,ticker_day from (select id,terminal_date::date ticker_day from terminal where not regular_open_allowed)""")
    check(q('select count(*) from stops').fetchall()==[(5,)],'stops')
    allow={v[0] for v in q("""select idx::bigint from sec where 结论='原行及金额一致' and 主体数='1'
         and 毛利相符='True' and 资产相符='True' and 利润表列示='True' and 资产负债表列示='True' and SEC财年=季包财年""").fetchall()}
    check(len(allow)==369,'uniform evidence criteria')
    return pins,allow
def build(db,pins,allow,td):
    counts=calculate(db,allow)
    q=db.execute
    fields=','.join(f's.{k}_pos {k}_rank,s.{k}_mid*{25 if k=="eq" else 50}.0/s.{k}_n {k}_pct' for k in METH)
    q(f"""create temp table ary_ranked as select b.d,b.sid,b.ticker_hint,b.cutoff,b.m_rank,b.m_pct,b.m_count,
       b.momentum_raw,b.mom_gap,b.pool_gap,b.hold_issue,b.venue_issue,b.identity_hint,b.idx,b.cik,b.accession,
       b.file_day,b.reportperiod,b.accepted,b.first_close,b.anchor,b.lastupdated,b.post_update,b.gp,b.assets,
       b.status old_status,b.direct_gp,b.direct_assets,b.versions,b.origins,b.revisions,b.old_cm,b.old_cg,b.old_eq,
       b.g_rank before_g,b.cg_rank before_cg,b.cm_rank before_cm,b.eq_rank before_eq,
       coalesce(s.added,false) added,if(s.added,'FY_ALIGNED_C',b.status) status,
       sec.结论 fsds,sec.SEC财年 sec_fy,sec.季包收到 package_received,{fields},
       count(s.g_pos) over(partition by b.d) g_count,count(s.eq_pos) over(partition by b.d) paired
       from baseline b left join scan s using(d,sid,idx) left join sec on b.idx=sec.idx::bigint""")
    check(q("""select count(*),count(distinct(d,sid)),count(distinct d),countif(m_rank is not null and g_rank is not null and eq_rank is null),
      countif(added and (before_g is not null or fsds!='原行及金额一致' or accepted>cutoff or anchor>cutoff or first_close>cutoff)) from ary_ranked""").fetchall()==[(346942,346942,132,0,0)],'board')
    check(not q("""select 1 from ary_ranked where (before_g is not null and g_rank is null)
      or (before_eq is not null and eq_rank is null) or abs(eq_pct-(cm_pct+cg_pct)/2)>1e-8 limit 1""").fetchall(),'drop')
    calendars(db,pins,td)
    check(not q("""select 1 from points p join dates d using(freq,signal_day,horizon,reason,cohort)
      join stops t on p.sid=t.sid and t.dt in (d.entry::date,d.endpoint::date) where p.eq_rank is not null limit 1""").fetchall(),'new halt association')
    check(q("select count(*) from current0 where seats=20").fetchall()==[(1584,)],'all windows')
    q("""copy (select * from ary_ranked order by d,sid) to ? (format parquet, compression zstd)""",[str(td/'月末全榜.parquet')])
    q("""copy (select n.signal_day 日期,n.horizon 月数,n.branch 分支,n.reason 窗口类型,n.cohort 阶段,
        l.scored 原同池,n.scored 新同池,l.missing 原缺端点,n.missing 新缺端点,l.top_missing 原前20缺端点,n.top_missing 新前20缺端点,
        n.top_zero_volume 前20零量,n.top_large_diff 前20价差,n.top_has_end_event 前20事件,
        (n.missing+n.zero_volume+n.bad_open+n.bad_volume=0) 仅基础齐备,false 开放收益
        from current0 n join last0 l using(freq,signal_day,horizon,reason,cohort,branch)
        where l.ver='年报直核' order by 1,2,3) to ? (format csv,header)""",[str(td/'窗口差异.csv')])
    check(len(rows(td/'窗口差异.csv'))==1584,'windows')
    edits=[]
    entries=[]
    metrics={}
    for k,title in zip(METH,NAMES):
        out=q(f"""select d,count(before_{k}),count({k}_rank),countif({k}_rank<=20),countif({k}_rank<=20 and
        coalesce(before_{k},21)>20),countif({k}_rank<=20 and added),countif({k}_rank<=20 and {k}_rank is distinct from before_{k})
        from ary_ranked group by d order by d""").fetchall()
        check(len(out)==132 and all(x[3]==20 for x in out),'seats')
        edits.extend([[title,*row] for row in out])
        metrics[k]=[sum(x[1] for x in out),sum(x[2] for x in out),sum(x[4] for x in out),sum(x[5] for x in out),sum(x[6] for x in out),sum(x[4]>0 for x in out)]
        entries.extend([[title,*v] for v in q(f"""select d,{k}_rank,ticker_hint,sid,before_{k},{k}_pct,added,accession,reportperiod,
             file_day,post_update,idx,fsds from ary_ranked where {k}_rank<=20 order by d,{k}_rank""").fetchall()])
    csvfile(td/'月度影响.csv',['榜单 月末 原可评 复排可评 前20席位 新成员 其中财年补入 名次变化席位'.split(),*edits])
    csvfile(td/'逐月前20.csv',['榜单 月末 名次 主档代码 永久ID 原名次 得分 年度标签补入 申报编号 期末 披露日 后更新 idx 季包'.split(),*entries])
    summary=q("""select cohort,count(*),sum(scored),sum(missing),sum(top_missing),countif(missing+zero_volume+bad_open+bad_volume=0)
      from current0 where reason='IN_PERIOD' and horizon=1 and branch='eq' group by cohort order by cohort""").fetchall()
    return counts,metrics,[list(map(lambda x:int(x) if not isinstance(x,str) else x,t)) for t in summary]
def execute():
    guard(OUT,4<<30)
    with external_output_lock(M/'V3.2年度复排.lock'),connect() as db,TemporaryDirectory(dir=PRIOR) as tmp:
        td=Path(tmp)
        pins,allow=inputs(db)
        n,metrics,summary=build(db,pins,allow,td)
        proof=dict(code=sha(CODE),sort=sha(SCRIPT),pins=pins,files={p.name:sha(p) for p in td.iterdir()},counts=list(n),
          metrics=metrics,summary=summary,grade='C',formal=False,returns_read=False,labels_released=0,
          scope='统一按原报号、真实起止、申报日、时点、同一主体、币种、直接值、季包列示及SEC两路年度标签核对。沿用旧版限制，36份年度冲突不加分。SEC同源，未确认历史真实收件。仅年度对照，P1原件另验，禁止作为历史有效性或当期放行。')
        write(td/REPORT.name,proof)
        if not OUT.exists():td.rename(OUT)
        check(read(REPORT)==proof and all(sha(OUT/n)==h for n,h in proof['files'].items()),'files')
        print(REPORT,sha(REPORT),n,metrics,summary)
if __name__=='__main__':execute()
