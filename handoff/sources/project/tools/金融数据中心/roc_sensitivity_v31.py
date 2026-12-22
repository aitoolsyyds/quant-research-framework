"""Grade C price sensitivity only. No post-signal inputs, outcomes or production ranks."""
from study_v31 import study,M,Path,PINS,pin,read,check
from coverage_v31 import INDEX,ROC
from research_price_reference import K
from check_price_v31 import CAT
from diagnostic_v31 import source

CHECK=M/'V3.1研究分级/3ea7b9516f1aa691/历史行情与算术复验.json'
TAIL=M/'V3.1研究分级/f54680f1b2fa11c0/极端行情输入追查.json'
PINS.update({CHECK:'8ab0b8ce99d5083def27e3378404653b728f80965b4b1e73d253a4d7dc9ffe9e',
    TAIL:'06db3339180d7b26275ecbf080435549fade47376203efca8819c614700e8b78',
    K/'split.json':'d595d5a1054c649afd41a637aa633418594618c5099623747dfb5a0a56dcc2a2',
    K/'split.parquet':'9172b317f9b617250237ef6a06d4d7f095b0b094d2f48e6af29999fb1e023721'})


def prepare(db):
    q=db.execute
    pins=read(CHECK)['pins']
    for p in (CAT,INDEX):
        pin(p,pins[str(p)])
    man=Path(read(CAT)['price']['path'])
    pin(man,pins[str(man)])
    prices=[pin(Path(x['path']),pins[x['path']]) for x in read(man)['partitions']]
    check(len(prices)==64,'prices')
    source(db,TAIL,'ROC两端行情','tail')
    q("""create temp table price as select permaticker::int id, ticker sym, date dt, source_row_id rid,
            close px from read_parquet(?) where date between '2014-12-01' and '2025-12-31'""",[prices])
    q("""create temp table ref as select ticker sym,date::date dt,ref_close::double px,ordinal,
         flags from read_parquet(?) where date between '2014-12-01' and '2025-12-31'""",[str(K/'split.parquet')])
    check(q('select count(*)=count(distinct(sym,dt)) from ref').fetchone()[0],'duplicate reference')
    q("""create temp table daily(d varchar,n int,scored int,paired int,large_close int,
          return_delta_gt1 int,trend_changes int,reversal_changes int,covered_trend int,covered_reversal int)""")
    q("""create temp table extremes as select security_id,observation_date d,modeled_roc_pct as saved,
        null::double alt,null::double ref_start,null::double ref_end,null::varchar status,
        null::bigint old_rank,null::bigint new_rank,null::bigint paired from tail where false""")
    for y in range(2015,2026):
        files=[pin(Path(p),pins[p]) for p, in q("""select result from read_parquet(?) where source=?
           and left(month,4)=?""",[str(INDEX),ROC,str(y)]).fetchall()]
        check(len(files)==12,y)
        q("""create or replace temp table joined as with legs as (
          select r.security_id,r.observation_date d,r.modeled_roc_pct v,r.lag_close x,r.current_close z,
            a.sym x_symbol,b.sym z_symbol, a.px x0,b.px z0,a.dt t0,b.dt t1,
            r.release_state,r.lag_source_row_id is not null p0,r.current_source_row_id is not null p1
          from read_parquet(?) r left join price a on a.rid=r.lag_source_row_id and a.dt=r.lag_day::date
          and a.id=substr(r.security_id,10)::int
          left join price b on b.rid=r.current_source_row_id and b.dt=r.observation_date::date
          and b.id=substr(r.security_id,10)::int)
          select l.*,a.px ax,b.px az,case when v is null then 'NO_ORIGINAL'
           when x_symbol<>z_symbol then 'SYMBOL_CHANGE'
           when a.ordinal is null or b.ordinal is null then 'NO_REFERENCE'
           when a.flags&15<>0 or b.flags&15<>0 or a.px<=0 or b.px<=0
               or a.px is null or b.px is null then 'INVALID_REFERENCE'
           else 'PAIRED' end status,
           if(status='PAIRED',(b.px/a.px-1)*100,null) alt,
           coalesce((a.flags&15=0 and abs(x-a.px)*100>a.px+1e-10) or
             (b.flags&15=0 and abs(z-b.px)*100>b.px+1e-10),false) large_close
          from legs l left join ref a on l.x_symbol=a.sym and l.t0=a.dt
          left join ref b on l.z_symbol=b.sym and l.t1=b.dt""",[files])
        check(q("""select count(*)=count(distinct(security_id,d)) and countif(x is distinct from x0 or
          z is distinct from z0 or (x0 is not null)<>p0 or (z0 is not null)<>p1 or
          release_state is distinct from 'HELD_CLOCK' or (alt is not null and not isfinite(alt)))=0 from joined""").fetchone()[0],y)
        q("""create or replace temp table comparison as with t as (
          select *,row_number() over(partition by d order by v desc,security_id) top_all,
            row_number() over(partition by d order by v,security_id) bottom_all from joined where v is not null)
          select d,security_id,v,alt,large_close,top_all,bottom_all,
            row_number() over(partition by d order by v desc,security_id) rt,
            row_number() over(partition by d order by alt desc,security_id) at0,
            row_number() over(partition by d order by v,security_id) rb,
            row_number() over(partition by d order by alt,security_id) ab
          from t where status='PAIRED'""")
        q("""insert into daily with a as (select d,count(*) n,count(v) scored from joined group by d)
           select a.d,a.n,a.scored,count(c.v),countif(c.large_close),countif(abs(c.v-c.alt)>1),
           countif(c.rt<=20 and c.at0>20),countif(c.rb<=20 and c.ab>20),
           countif(c.top_all<=20),countif(c.bottom_all<=20) from a left join comparison c using(d) group by all""")
        q("""insert into extremes select j.security_id,j.d,j.v,j.alt,j.ax,j.az,j.status,c.rt,c.at0,t.paired
           from joined j join daily t using(d) left join comparison c using(d,security_id)
           where j.v>1000""")
    check(q("""select count(*),count(distinct d),sum(n),sum(scored),min(paired)>=20
         from daily""").fetchone()==(2766,2766,7265747,7246221,True),'dates')
    check(q("""select count(*),countif(t.modeled_roc_pct is distinct from e.saved)
        from extremes e full join tail t on t.security_id=e.security_id and t.observation_date=e.d""").fetchone()==(140,0),'tail')
    q("""create temp table impact as select e.*,a_risk,former,last_ticker,start_px,end_px,
         abs(e.alt-e.saved) abs_pp, a_risk&16>0 newer_difference,
         case when alt is null then 'UNPAIRED'
              when abs_pp<1e-10 then 'SAME_RETURN' when abs_pp<=1 then 'WITHIN_ONE_PP'
              else 'OVER_ONE_PP' end diagnostic
         from extremes e join tail t on t.security_id=e.security_id and t.observation_date=e.d""")
    return dict(columns=['paired','large_close','return_delta_gt1pp','trend_days_changed','reversal_days_changed',
        'trend_substitutions','reversal_substitutions','trend_top20_pairs','reversal_top20_pairs'],
        daily=list(q("""select sum(paired),sum(large_close),sum(return_delta_gt1),countif(trend_changes>0),
          countif(reversal_changes>0),sum(trend_changes),sum(reversal_changes),
          sum(covered_trend),sum(covered_reversal) from daily""").fetchone()),
        tail_columns=['newer_difference','diagnostic','rows','changed_rank','changed_membership'],
        tail=[list(x) for x in q("""select newer_difference,diagnostic,count(*),countif(old_rank<>new_rank),
            countif((old_rank<=20)<>(new_rank<=20)) from impact group by all order by all""").fetchall()]),[
        ('按日同池敏感性','daily','d'),('极端窗口同池敏感性','impact','security_id,d')]


if __name__=='__main__':
    study(__file__,'ROC两源同池敏感性','C 级隔离诊断。按原批次行号、原代码、原交易日对照 Kibot 拆股报价。仅对两端同代码且双方有值的相同子集比较，不证明身份连续性。按永久编号展示并列，不使用未来收益。1 个百分点只作差异描述，原 49 个提示按后续版本标记。',prepare,'03')
