"""Independent replay of frozen price calculations, preserving the two separate NATR starts."""
from pathlib import Path
from math import isclose
from diagnostic_v31 import PRIOR, PINS, run, check, pin, read
from research_gp_clock import CAL
from coverage_v31 import INDEX,PLAN,ROC,NATR,MOM

AUDIT=PLAN.parent.parent/'公共输入/行情核对/full-daily-v1-r2/行情核对.json'
CAT=PLAN/'公共输入候选索引.json'
PINS.update({AUDIT:'2e9e7ebf8609f559eec8bbf54c5772597f968a37ddbb7e2889ec5f799d381c9d',
    CAT:'d9725d41187cdb734621dcb000046b8208dae6f3716a7861c7d132794209676d',
    INDEX:'880a08a88dde072d0f83ace3abf487b47a30a3819060a30309f02fdec4e73cc7',
    CAL:'da2ef1d5961a59f1e42581b83c45fa574de93f42a40255010300a7784040be14'})


def prepare(db):
    q=db.execute
    audit=read(AUDIT)
    source=AUDIT.parent/'输入摘要.json'
    pin(source,audit['input_sha256'])
    hashes=read(source)
    manifest=Path(read(CAT)['price']['path'])
    pin(manifest,hashes[str(manifest)])
    prices=[pin(Path(k['path']),hashes[k['path']]) for k in read(manifest)['partitions']]
    check(len(set(prices))==64 and not any(audit['mismatches'].values()),'prices')
    for alias,k in [('mo',MOM),('ro',ROC),('na',NATR)]:
        files=[pin(Path(p),h) for p,h in q('select result,result_sha256 from read_parquet(?) where source=?',
              [str(INDEX),k]).fetchall()]
        check(len(set(files))==132,k)
        db.read_parquet(files).create_view(alias)
    q("""create temp table wanted as select distinct substr(security_id,10)::bigint id from na
        union select distinct substr(security_id,10)::bigint id from mo""")
    q("""create temp table cal as with sessions as (select session_date d, "close"::timestamptz finish,
         row_number() over(order by session_date)-1 i,
         dense_rank() over(order by left(session_date,7)) mn,
         max(session_date) over(partition by left(session_date,7))=session_date as eom
         from read_csv(?,all_varchar=true) where session_date between '2014-01-01' and '2025-12-31')
         select * from sessions""",[str(CAL)])
    days=[r[0] for r in q('select d from cal order by i').fetchall()]
    check(len(days)==3018 and days[0]=='2014-01-02' and days[1007]=='2018-01-02','days')
    q("""create temp table px as select permaticker id,i::integer i,source_row_id rowid0,high,low,
         p.close px,closeadj adj from read_parquet(?) p join wanted on p.permaticker=wanted.id
         join cal on p.date=cal.d::date""",[prices])
    check(not q('select id,i from px group by all having count(*)<>1 limit 1').fetchall(),'duplicate quote')
    print('verified price sources',len(prices),flush=True)
    q("""create temp table ends as select m.security_id,m.observation_date,m.modeled_return v,m.numerical_status,
        substr(m.security_id,10)::bigint id,e.i,t.mn-e.mn diff,
        m.source_row_ids[13-diff] saved_id,m.closeadj[13-diff] saved_price
        from mo m join cal t on m.observation_date=t.d and t.eom and
        m.cutoff_utc::timestamptz=t.finish+interval '1 second'
        join cal e on e.mn between t.mn-12 and t.mn-1 and e.eom
        where m.release_state='HELD_CLOCK'""")
    q("""create temp table replayed as select security_id,observation_date,v,numerical_status,
        count(*) slots,count(adj) n,countif(saved_price is distinct from adj or rowid0 is distinct from saved_id) bad,
        arg_min(adj,diff)/arg_max(adj,diff)-1 value0
        from ends left join px using(id,i) group by all""")
    check(q("""select count(*),count(distinct (security_id,observation_date)),sum(slots),sum(bad),count(v),
        countif(slots<>12 or (v is null)<>(n<12) or (v is null)<>(numerical_status!='VALID')
        or (v is not null and (not isfinite(value0) or abs(value0-v)>=1e-11*greatest(1,abs(v)))))
        from replayed""").fetchone()==(346942,346942,4163304,0,319203,0),'momentum')
    q("""create temp table months as select observation_date,count(*) n,count(v) verified,
        max(abs(v-value0)) max_delta from replayed group by 1""")
    q('drop table ends')
    q('drop table replayed')
    print('verified momentum',flush=True)
    q("""create temp table lagcheck as select c.d,
        count(*) n,count(r.modeled_roc_pct) verified,
        countif(l.px is distinct from r.lag_close or h.px is distinct from r.current_close
            or l.rowid0 is distinct from r.lag_source_row_id or h.rowid0 is distinct from r.current_source_row_id
            or c.i-10<>d0.i or r.release_state is distinct from 'HELD_CLOCK') bad
        from ro r join cal c on c.d=r.observation_date join cal d0 on d0.d=r.lag_day
        left join px l on l.id=substr(r.security_id,10)::bigint and l.i=c.i-10
        left join px h on h.id=substr(r.security_id,10)::bigint and h.i=c.i group by 1""")
    check(q("select count(*),sum(n),sum(verified),sum(bad) from lagcheck").fetchone()
          ==(2766,7265747,7246221,0),'ROC prices')
    print('verified ROC locators',flush=True)
    q("""create temp table target as select substr(security_id,10)::bigint id,i::integer i,
        seed_date,prefix_sessions,first_missing_day,numerical_status,atr,na.close saved_close,
        modeled_natr_pct v,release_state from na join cal on observation_date=d""")
    check(q('select count(*),count(distinct(id,i)) from target').fetchone()==(7265747,7265747),'NATR keys')
    q("""create temp table prefix as select id,if(i<1007,0,1007) seed,max(i) last_i
        from target group by 1,2""")
    stream=q("""with streampx as (
        select * from px union all
        select t.id,t.i,null,null,null,null,null from target t anti join px using(id,i))
        select p.id,p.seed,x.i,x.high,x.low,x.px,t.numerical_status,t.atr,t.saved_close,
        t.v,t.first_missing_day,t.seed_date,t.prefix_sessions,t.release_state
        from prefix p join streampx x on x.id=p.id and x.i between p.seed and p.last_i
        left join target t on x.id=t.id and x.i=t.i order by p.id,x.i""")
    totals=[[0,0,0,0,0.] for _ in days]
    current=None
    while rows:=stream.fetchmany(50000):
        for sid,seed,i,h,l,close,status,atr,price,pct,gap,start,n,release in rows:
            if current!=(sid,seed):
                current=sid,seed
                prev_i,prev_close,first_gap,state=seed-1,None,None,0.
            if (prev_i+1!=i or close is None) and first_gap is None:
                first_gap=days[prev_i+1]
            step=i-seed
            if step>0 and first_gap is None:
                tr=max(h,prev_close)-min(l,prev_close)
                if step<14:
                    state+=tr
                elif step==14:
                    state=(state+tr)/14
                else:
                    state=(state*13+tr)/14
            prev_i,prev_close=i,close
            if status is None:
                continue
            expected=('MISSING_SEED' if first_gap==days[seed] else 'BROKEN_PREFIX') if first_gap else (
                'WARMUP' if step<14 else 'VALID')
            check((status,gap,price,start,n,release)==(expected,first_gap,close,days[seed],step+1,'HELD_CLOCK'),
                  (sid,i,status,expected,'prefix'))
            day=totals[i]
            day[0]+=1
            if expected=='VALID':
                value=100*state/close
                check(isclose(state,atr,abs_tol=1e-11,rel_tol=1e-12) and
                     isclose(value,pct,abs_tol=1e-11,rel_tol=1e-12),(sid,i,'natr'))
                day[1]+=1
                day[4]=max(day[4],abs(value-pct))
            else:
                check(pct is None and atr is None,'null')
                day[2 if expected=='MISSING_SEED' else 3]+=1
    counts=[sum(day[j] for day in totals) for j in range(4)]
    check(counts==[7265747,5195802,2037410,32535],('NATR coverage',counts))
    q('create temp table daily(d varchar,seed varchar,n int,verified int,missing_seed int,warmup int,max_delta double)')
    db.executemany('insert into daily values (?,?,?,?,?,?,?)',
        [(d,days[0 if i<1007 else 1007],*totals[i]) for i,d in enumerate(days) if totals[i][0]])
    check(not q("select 1 from daily full join lagcheck using(d) where daily.n is distinct from lagcheck.n limit 1").fetchall(),'periods')
    return dict(monthly=[346942,319203],roc=[7265747,7246221],natr=counts,
        max_natr_error=max(t[-1] for t in totals),max_momentum_error=q('select max(max_delta) from months').fetchone()[0]),[
        ('动量逐月','months','observation_date'),('ROC逐日','lagcheck','d'),('NATR逐日','daily','d')]


if __name__=='__main__':
    run(__file__,'历史行情与算术复验','核实旧版存档行情及算术。只复验旧键，不添加新结果、择优选分支、开封收益或变更资格。',prepare)
