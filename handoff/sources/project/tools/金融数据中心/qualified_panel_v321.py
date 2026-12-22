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
OUT=BASE/('资格合并重排-'+sha(CODE)[:12])
REPORT=OUT/'全期核对.json'
LABELS={'m':'动量','g':'毛利','cm':'同池动量','cg':'同池毛利','eq':'等权','up':'追涨','down':'反转'}


from class_history_v321 import sources as initial_sources,REPORT as PRIOR
from research_product_patch import REPORT as PATCH
from research_product_independent import REPORT as DUAL
from research_ads_independent import REPORT as CONVERSION


def sources(db,pins):
    initial_sources(db,pins)
    for report,h,k,view in [
        (PATCH,'89545bd60d0c6954d5e2132a7e3e2d494e8e474ac250e2e6018ebef2420f4d1b','资格调整并集','adjustments'),
        (DUAL,'a49904cb17deef04ce66558a567ac924e53f354efb7a2195d3ae5222807a6d0d','实际范围','confirmation'),
        (CONVERSION,'100b40d5fef2a384d4cd14fb86ab41c3fd0c997dbad2572956a532ccc89ab4b9','逐键核对','conversion')]:
        bind(report,h,pins)
        check(not read(report)['applied'] and not read(report)['eligible'],'trial only')
        file=k+'.parquet'
        db.read_parquet(bind(report.parent/file,read(report)['files'][file],pins)).create_view(view)
    bind(PRIOR,'c5520c1f2d6e27b5b33009984006194b582ade9cc527194a9c81e711c4cf8c19',pins)
    q=db.execute
    check(q('select count(*),count(distinct(id,clock,observation)),countif(use_allowed) from adjustments').fetchall()==[(54070,54070,0)],'ledger')
    q("""create temp table scope as select 'SHARADAR:'||id sid,observation d,decision asof_day,
        clock='month' monthly,restriction,issue from adjustments""")
    check(q("""select count(*) from (select distinct 'SHARADAR:'||id sid,d,monthly,asof_day from confirmation)
          join scope using(sid,d,monthly,asof_day) where restriction='PRODUCT_PROOF_ONLY'""").fetchall()==[(12401,)],'dual proof')
    q("create temp table tracing as select *,null::varchar symbol0,null::int old1,null::int old2,null::int old3 from scope where false")


def panel(db,year,monthly,tmp,pins,summary,leaders,cases):
    q=db.execute
    name='月末' if monthly else '每日'
    r=BASE/year/'核对.json'
    bind(r,read(H)['parts'][year],pins)
    k=name+'诊断.parquet'
    check(not read(r)['returns_read'],'sealed')
    db.read_parquet(bind(r.parent/k,read(r)['files'][k],pins)).create_view('src',replace=True)
    check(not q("select 1 from src join review using(sid) where src.ticker_hint is distinct from review.ticker_hint limit 1").fetchall(),'mapping')
    prev=year+name+'.parquet'
    db.read_parquet(bind(PRIOR.parent/prev,read(PRIOR)['files'][prev],pins)).create_view('prev',replace=True)
    rank_cols='m_rank,g_rank,eq_rank' if monthly else 'up_rank,down_rank,null'
    q(f"""insert into tracing select a.*,p.ticker_hint,{rank_cols} from scope a left join prev p using(d,sid)
           where monthly={monthly} and left(d,4)='{year}'""")
    check(not q(f"""select 1 from src s join scope a using(d,sid)
       where a.monthly={monthly} and s.asof_day is distinct from a.asof_day limit 1""").fetchall(),'decision misaligned')
    cols='m2,g2,cm2,cg2,m_pos,g_pos,cm_pos,cg_pos,eq_pos' if monthly else 'up2,down2,up_pos,down_pos'
    join='join dates using(d)' if monthly else ''
    q(f"""create or replace temp table b as select d,sid,ticker_hint,lag_day,boundary,{cols},
        case when restriction in ('PRODUCT_PROOF_ONLY','EXCLUDE_UNIT_ONLY','EXCLUDE_FROM_XNAS_COMMON_KEEP_OLD') then issue
         when ads and (boundary is null or d<boundary) then 'ADS_OR_UNRESOLVED'
         when d>=boundary and (lag_day is null or lag_day<boundary) then 'CROSSING' end reason
        from src {join} left join review using(ticker_hint,sid)
         left join (select sid,d,issue,restriction from scope where monthly={monthly}) using(sid,d)""")
    # f2 is twice the original mean rank. It preserves every tie and relative order.
    fields=['m','g','cm','cg'] if monthly else ['up','down']
    select=[]
    for f in fields:
        test="reason is null" if f!='g' else "(reason is null or reason='CROSSING')"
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
    check(not q(f"""select 1 from final join scope using(d,sid) where monthly={monthly} and
        ({"m_rank is not null or g_rank is not null or eq_rank is not null" if monthly else "up_rank is not null or down_rank is not null"}) limit 1""").fetchall(),'unhandled ledger')
    check(not q(f"""select 1 from conversion c join final on final.sid='SHARADAR:'||c.id and final.d=c.d
        where c.monthly={monthly} and c.investigate and
        ({"(c.purpose='MOM12_1' and m_rank is not null) or (c.purpose='GP_AT' and g_rank is not null)" if monthly else "c.purpose='ROC10' and up_rank is not null"}) limit 1""").fetchall(),'transition exposure')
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
        check(db.execute('select count(*),count(distinct(sid,d,monthly)) from tracing').fetchall()==[(54070,54070)],'trace')
        db.execute("copy (select * from tracing order by d,sid,monthly) to ? (format parquet,compression zstd)",[str(tmp/'资格逐键对照.parquet')])
        impact=db.execute("""select restriction,issue,monthly,count(*),count(symbol0),count(old1),count(old2),count(old3),
              count(*) filter(old1<=20),count(*) filter(old2<=20),count(*) filter(old3<=20) from tracing group by all order by 1,2,3""").fetchall()
        csvfile(tmp/'资格影响.csv',['原限制 事项 是否月末 登记键 原池有键 前版动量或追涨有分 前版毛利或反转有分 前版等权有分 动量或追涨前20 毛利或反转前20 等权前20'.split(),*impact])
        for name,data in [('逐期覆盖',summary),('前20变化',leaders),('类别及跨券键',cases)]:csvfile(tmp/(name+'.csv'),data)
        report=dict(code=sha(CODE),pins=pins,stats=stats,files={p.name:sha(p) for p in sorted(tmp.iterdir())},formal=False,
           returns_read=False,labels_released=False,grade='C',scope='前版指定证券变动叠加历史资格调整并集。按原观察和决策键暂缓非普通股、单位证券和场所冲突，未匹配记录只列示。完整保留应有键。按年月频率、d、sid 回连原始诊断。仅提供更正后名次与百分位。原池资格未整体验收，其他未决限制继续适用。')
        write(tmp/REPORT.name,report)
        if not OUT.exists():tmp.rename(OUT)
        check(read(REPORT)==report and all(sha(OUT/k)==v for k,v in report['files'].items()),'readback')
        record('05',REPORT)
        print(REPORT,sha(REPORT),len(cases)-1,len(leaders)-1)


if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):main()
