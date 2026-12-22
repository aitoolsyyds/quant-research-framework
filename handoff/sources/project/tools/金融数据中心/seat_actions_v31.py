"""Investigate changed seats only. Calendar overlaps are clues, not evidence of identity or causation."""
from center import O
from study_v31 import study, Path, read, check, pin, PINS, M
from diagnostic_v31 import source
from research_price_reference import K
from coverage_v31 import INDEX, ROC
from check_price_v31 import CAT

ACTIONS=O/'02_标准化数据/actions/20261213-r1/manifest.json'
PRE=M/'V3.1研究输入/c52342240b2e2576/ROC两源同池敏感性.json'
PINS.update({ACTIONS:'d4184d8abd3130fde7c8c1819a6ce83362acc8c5a90cf829c20d91cef5f52254',
             PRE:'d39f5a2ca9dc0e448246b9ee08ba98f1e3ae57efe0a353bbef4310de5c5583d5'})


def prepare(db):
    q=db.execute
    source(db,PRE,'按日同池敏感性','baseline')
    pv=read(PRE)['pins']
    for p in (INDEX,CAT,K/'split.parquet'):
        pin(p,pv[str(p)])
    man=Path(read(CAT)['price']['path'])
    pin(man,pv[str(man)])
    files=[pin(Path(x['path']),pv[x['path']]) for x in read(man)['partitions']]
    actions=[pin(Path(n),h) for n,h in read(ACTIONS)['files'].items()]
    q("""create temp table ev as select ticker,date::date dt,action,value,contraticker from read_parquet(?)""",[actions])
    check(q('select count(*) from ev').fetchone()[0]==read(ACTIONS)['rows'],'actions coverage')
    q("""create temp table px as select a.source_row_id rid,a.ticker,a.date dt,a.permaticker sid,
         a.close p,a.closeunadj raw,b.ref_close::double ref,b.ordinal from read_parquet(?) a join read_parquet(?) b
         on a.ticker=b.ticker and a.date=b.date::date where a.date between '2014-12-01' and '2025-12-31'
         and b.ordinal is not null and b.flags&15=0 and b.ref_close>0""",[files,str(K/'split.parquet')])
    for yr in range(2015,2026):
        paths=[pin(Path(p),pv[p]) for p, in q("select result from read_parquet(?) where source=? and left(month,4)=?",
            [str(INDEX),ROC,str(yr)]).fetchall()]
        check(len(paths)==12,'months')
        q("""create or replace temp table paired as select r.security_id id,x.ticker,x.dt t0,y.dt t1,
           x.rid r0,y.rid r1,x.ordinal o0,y.ordinal o1,x.p p0,y.p p1,x.raw u0,y.raw u1,x.ref q0,y.ref q1,
           r.modeled_roc_pct v,(q1/q0-1)*100 alt from read_parquet(?) r
           join px x on r.lag_source_row_id=x.rid join px y on r.current_source_row_id=y.rid and x.ticker=y.ticker
           where r.modeled_roc_pct is not null and x.dt=r.lag_day::date and y.dt=r.observation_date::date
           and x.sid=y.sid and x.sid::int=substr(r.security_id,10)::int""",[paths])
        for line,order in [('trend','desc'),('reversal','asc')]:
            q(f"""create or replace temp table ranked as select *,row_number() over(partition by t1 order by v {order},id) i,
              row_number() over(partition by t1 order by alt {order},id) j from paired""")
            check(q(f"""with a as (select t1::varchar d,count(*) nrows,countif(i<=20 and j>20) delta
              from ranked group by 1) select count(*) from (select * from baseline where left(d,4)='{yr}') b
              full join a using(d) where a.nrows is distinct from b.paired or a.delta is distinct from b.{line}_changes""").fetchone()[0]==0,'day audit')
            stmt='create temp table moves as' if yr==2015 and line=='trend' else 'insert into moves'
            q(f"""{stmt} select '{line}' variant, if(i<=20,'OUT','IN') direction,*,abs(v-alt) delta_pp
                 from ranked where (i<=20)<>(j<=20)""")
    q("""create temp table event_hits as select m.variant,m.id,m.t1,m.ticker,e.dt,e.action,e.value,e.contraticker
       from moves m join ev e on m.ticker=e.ticker and m.t0<e.dt and e.dt<=m.t1""")
    q("""create temp table audit as with a as (select variant,id,t1,count(*) hits,
        countif(action in ('split','adrratiosplit')) splits,countif(action='dividend') dividends
        from event_hits group by all)
        select m.*,coalesce(a.hits,0) events_in_window,coalesce(splits,0) split_events,
          coalesce(dividends,0) dividend_events, false released from moves m left join a using(variant,id,t1)""")
    check(q('select count(*),count(distinct(variant,id,t1)),countif(released) from audit').fetchone()==(14050,14050,0),'movement')
    rows=q("""select variant,direction,count(*),countif(split_events>0),countif(dividend_events>0),
       countif(events_in_window=0),countif(delta_pp<1e-9),countif(delta_pp>1),
       countif(events_in_window=0 and delta_pp>1),countif(abs((p1/p0-1)*100-v)>1e-9)
       from audit group by all order by 1,2""").fetchall()
    return dict(columns=['variant','direction','rows','split','dividend','no_event','unchanged','over_1pp',
         'over_1pp_no_event','formula_mismatch'],counts=[list(x) for x in rows]),[
        ('替换双方行情与席位','audit','variant,t1,id'),('同代码窗口内公司行动','event_hits','variant,t1,id,dt,action,contraticker')]


if __name__=='__main__':
    study(__file__,'前20变化与公司行动','C 级。固定共同子样本从原行情切换到对照行情，IN 为进入，OUT 为退出。只查起点后至终点的同代码行动。无同码记录不能证明无事件，重合不能证明差异由事件引起。',prepare,'03')
