"""Rebuild 11 yearly C-grade panels. Store rank columns only, bind original data by year/key."""
from pathlib import Path
from tempfile import TemporaryDirectory
from center import M,guard,check,read,write,sha,external_output_lock
from trial_v32 import task_check,bind,csvfile,record
from verify_trial_v32 import rows
from security_transition_v321 import BASE,SCHEDULE,H
from identity_bridge_v321 import REPORT as BRIDGE
from normalize import connect

CODE=Path(__file__).resolve()
OUT=BASE/('历史类别重排-'+sha(CODE)[:12])
REPORT=OUT/'全期核对.json'
LABELS={'m':'动量','g':'毛利','cm':'同池动量','cg':'同池毛利','eq':'等权','up':'追涨','down':'反转'}


def sources(db,pins):
    bind(BRIDGE,'eb292d20c8b380ad4c40530640739730cb17ce4412ec80a7acfcff922e38bd0b',pins)
    for k,v in read(BRIDGE)['files'].items():bind(BRIDGE.parent/k,v,pins)
    bind(H,'193f80f99501dcde259926dbedd02b40c99823c69443327222814954c06fdab8',pins)
    bind(SCHEDULE,'9a802baa23d58fbb904432dc20cc2f78f6d9013d728ee3f139c2a7dc429867ab',pins)
    name='观察起止时间.parquet'
    db.read_parquet(bind(SCHEDULE.parent/name,read(SCHEDULE)['files'][name],pins)).create_view('calendar')
    db.execute("create temp table dates as select d,lag(d,12) over(order by d) lag_day from (select distinct signal_day::varchar d from calendar where freq='long' and not opened)")
    check(db.execute('select count(*) from dates').fetchall()[0]==(132,),'monthly')
    keys=[(r['代码'],r['永久编号'],r['最早可能转为普通股日'] or None,True) for r in rows(BRIDGE.parent/'历史类别.csv')]
    keys.extend([('TTGT','SHARADAR:195105','2024-12-03',False),('LLYVA','SHARADAR:640301','2025-12-16',False),('LLYVK','SHARADAR:640300','2025-12-16',False)])
    db.execute('create temp table review(ticker_hint varchar,sid varchar,boundary varchar,ads boolean)')
    db.executemany('insert into review values(?,?,?,?)',keys)


def panel(db,year,monthly,tmp,pins,summary,leaders,cases):
    q=db.execute
    name='月末' if monthly else '每日'
    r=BASE/year/'核对.json'
    bind(r,read(H)['parts'][year],pins)
    k=name+'诊断.parquet'
    check(not read(r)['returns_read'],'sealed')
    db.read_parquet(bind(r.parent/k,read(r)['files'][k],pins)).create_view('src',replace=True)
    check(not q("select 1 from src join review using(sid) where src.ticker_hint is distinct from review.ticker_hint limit 1").fetchall(),'mapping')
    cols='m2,g2,cm2,cg2,m_pos,g_pos,cm_pos,cg_pos,eq_pos' if monthly else 'up2,down2,up_pos,down_pos'
    join='join dates using(d)' if monthly else ''
    q(f"""create or replace temp table b as select d,sid,ticker_hint,lag_day,boundary,{cols},
        case when ads and (boundary is null or d<boundary) then 'ADS_OR_UNRESOLVED'
         when d>=boundary and (lag_day is null or lag_day<boundary) then 'CROSSING' end reason
        from src {join} left join review using(ticker_hint,sid)""")
    # f2 is twice the original mean rank. It preserves every tie and relative order.
    fields=['m','g','cm','cg'] if monthly else ['up','down']
    select=[]
    for f in fields:
        test="reason is null" if f!='g' else "reason is distinct from 'ADS_OR_UNRESOLVED'"
        val=f"case when {test} then {f}2 end"
        select.append(f"{val} as {f}key")
    q("create or replace temp table v as select *,"+','.join(select)+" from b")
    parts=[]
    for f in fields:
        key=f+'key'
        w=f'partition by d order by {key} asc nulls last'
        parts.append(f"""case when {key} is not null then (rank() over({w})*2-1+count(*) over(partition by d,{key}))::int end {f}r,
          count({key}) over(partition by d)::int {f}n""")
    q("create or replace temp table w as select *,"+','.join(parts)+" from v")
    if monthly:fields.append('eq')
    output=[]
    for f in fields:
        score=f+'r' if f!='eq' else '(cmr+cgr)'
        n=f+'n' if f!='eq' else 'cmn'
        mult=50 if f!='eq' else 25
        output.append(f"""case when {score} is not null then row_number() over(partition by d order by {score} desc nulls last,sid)::int end {f}_rank,
           {mult}.*{score}/nullif({n},0) {f}_pct,{n} {f}_count""")
    q("create or replace temp table final as select d,sid,ticker_hint,reason,"+','.join(output)+" from w")
    size=q('select count(*),count(distinct(d,sid)),count(distinct d),countif(reason is not null) from final').fetchall()[0]
    check(size[0]==size[1]==q('select count(*) from src').fetchall()[0][0],'loss')
    if monthly:check(not q('select 1 from final where (m_rank is not null and g_rank is not null) != (eq_rank is not null) limit 1').fetchall(),'common')
    cases.extend(q(f"""select '{name}',d,sid,ticker_hint,boundary,lag_day,reason,{"m_pos,g_pos,eq_pos" if monthly else "up_pos,down_pos,null::int"}
        from b where reason is not null order by d,sid""").fetchall())
    for f in fields:
        counts=q(f"""select d,count(*),count({f}_pos),count({f}_rank),max({f}_count),
          countif({f}_pos is distinct from {f}_rank),countif({f}_pos<=20 and ({f}_rank>20 or {f}_rank is null)),
          max({f}_rank),count(distinct {f}_rank) from final join b using(d,sid) group by d order by d""").fetchall()
        for d,pool,orig,n,expect,diff,miss,highest,nd in counts:
            check(orig>=n==expect==(highest or 0)==nd,'denominator')
            summary.append([name,LABELS[f],d,pool,orig,n,diff,miss])
        leaders.extend(q(f"""with old as (select d,{f}_pos pos,ticker_hint t,sid from b where {f}_pos<=20),
            new as (select d,{f}_rank pos,ticker_hint t,sid from final where {f}_rank<=20)
            select '{name}','{LABELS[f]}',d,pos,old.t,old.sid,new.t,new.sid from old full join new using(d,pos)
            where old.sid is distinct from new.sid order by d,pos""").fetchall())
    dest=tmp/(year+name+'.parquet')
    guard(dest)
    q("copy (select * from final order by d,sid) to ? (format parquet,compression zstd)",[str(dest)])
    check(q("select count(*) from read_parquet(?)",[str(dest)]).fetchall()[0][0]==size[0],'readback')
    return list(size)


def main():
    task_check()
    guard(OUT,8<<30)
    pins={}
    summary=['频率 分支 日期 原池 原评分 新评分 名次改变含隔离 前20离开'.split()]
    leaders=['频率 分支 日期 名次 原代码 原编号 新代码 新编号'.split()]
    cases=['频率 日期 永久ID 代码 边界日 窗口起点 原因 原动量或追涨 原毛利或反转 原等权'.split()]
    with TemporaryDirectory(dir=BASE) as td,connect() as db:
        tmp=Path(td)/'out'
        tmp.mkdir()
        sources(db,pins)
        stats={}
        for year in map(str,range(2015,2026)):
            stats[year]=[panel(db,year,f,tmp,pins,summary,leaders,cases) for f in [True,False]]
            print(year,stats[year],flush=True)
        check([sum(z[i][2] for z in stats.values()) for i in [0,1]]==[132,2766],'calendar')
        for name,data in [('逐期覆盖',summary),('前20变化',leaders),('类别及跨券键',cases)]:csvfile(tmp/(name+'.csv'),data)
        report=dict(code=sha(CODE),pins=pins,stats=stats,files={p.name:sha(p) for p in sorted(tmp.iterdir())},formal=False,
           returns_read=False,labels_released=False,grade='C',scope='仅覆盖指定八个存托股相关历史编号及三个同码变更。完整保留应有键。按年月频率、d、sid 回连原始诊断。仅提供更正后名次与百分位。原池资格未整体验收，其他未决限制继续适用。')
        write(tmp/REPORT.name,report)
        if not OUT.exists():tmp.rename(OUT)
        check(read(REPORT)==report and all(sha(OUT/k)==v for k,v in report['files'].items()),'readback')
        record('05',REPORT)
        print(REPORT,sha(REPORT),len(cases)-1,len(leaders)-1)


if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):main()
