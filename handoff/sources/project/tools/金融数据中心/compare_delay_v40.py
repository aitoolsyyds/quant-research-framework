"""Independently rebuild drift bounds with absolute traded weights and compare paired signals."""
import csv,math,itertools
from pathlib import Path
from tempfile import TemporaryDirectory
from returns_v40 import M,guard,check,external_output_lock,connect,read,write,now,sha,METHODS
from session_delay_v40 import OUT as Y,load,X,BASE
CODE=Path(__file__).resolve()
OUT=X/('延迟对照-'+sha(CODE)[:12])
NOTE='辅助结果。边界单列。原始和延后一天的同键差只对共同可见部分计差，分母为原名单与原池。未核金额保留，不能当作可实现收益。'
def bands(old,new,terminal):
    if not old:return (1.,)*4
    valid={s:v for s,v in old.items() if v is not None}
    mass=math.fsum(valid.values())
    check(mass>0 and min(valid.values())>=0,'positive mass')
    unknown=old.keys()-valid.keys()
    k=len(unknown & new.keys())
    w=1/len(new)
    keep=[valid[t]/mass for t in new.keys() & valid.keys()]
    all_out=math.fsum(valid[t] for t in valid.keys()-new.keys())/mass
    purchases=w*len(new.keys()-old.keys())
    def known(u):
        return purchases+all_out*(1-u)+math.fsum(abs(v*(1-u)-w) for v in keep)+terminal
    v0=known(0)+k*w
    if not unknown:return (v0,)*4
    def at(max_u):
        best=min(max_u,k*w)
        # Closest allocation spreads unknown mass across retained names. Farthest puts it all on one.
        worst=max_u+k*w-(2*min(w,max_u) if k==len(unknown) else 0)
        return known(best)+abs(best-k*w),max(v0,known(max_u)+worst)
    return at(2*len(unknown)/(mass+2*len(unknown)))+at(1.)
def compare(db):
    q=db.execute
    records=[]
    ref={(r['method'],r['scope'],r['d']):r for r in csv.DictReader((BASE/'逐期时点.csv').open())}
    cur=q("""select lane,d,sid,cm,cg,eq,up_r,down_r,1+late+late_extra,1+new_price+new_extra,
       1+ret+extra from y order by lane,d,sid""")
    def stream():
        while batch:=cur.fetchmany(65536):yield from batch
    prev={}
    peak=0.
    for (lane,d),group in itertools.groupby(stream(),key=lambda r:r[:2]):
        rows=list(group)
        n=len(rows)
        date=str(d)
        regular=int(ref['cm' if lane=='long' else 'up_r','top20',date]['seq'])
        count=70 if lane=='long' else 1508
        total=70 if lane=='long' else 1507
        def update(key,subset):
            vals=[]
            for col in (8,9,10):
                if col==9 and regular>total:continue
                end=regular==(total if col==9 else count)
                curr={r[2]:r[col] for r in subset}
                vals.append(bands(prev.get((key,col)),curr,end))
                prev[key,col]=curr
            return vals
        pool=update(lane,rows)
        for i,method in enumerate(METHODS,3):
            if rows[0][i] is None:continue
            ordered=sorted(rows,key=lambda r:r[i])
            for scope,k in [('top20',20),('fifth',math.ceil(n/5))]:
                sides=update((method,scope),ordered[:k])
                old=ref.pop((method,scope,date))
                for s0,p0,a,b in [(sides[0],pool[0],'close_low','close_high'),(sides[-1],pool[-1],'orig_low','orig_high')]:
                    peak=max(peak,abs(s0[0]-p0[1]-float(old[a])),abs(s0[1]-p0[0]-float(old[b])))
                peak=max(peak,abs(sides[0][2]-pool[0][3]-float(old['wide_low'])),
                         abs(sides[0][3]-pool[0][2]-float(old['wide_high'])))
                if regular>total:continue
                so,po=sides[1],pool[1]
                records.append([method,scope,d,regular,total,*so,*po])
    check(peak<1e-9 and not ref and len(records)==6448,(peak,len(ref),len(records)))
    q("""create temp table bounds(method varchar,scope varchar,d date,seq2 integer,total2 integer,
      s_lo double,s_hi double,s_lo_open double,s_hi_open double,b_lo double,b_hi double,b_lo_open double,b_hi_open double)""")
    q("insert into bounds select "+','.join(['unnest(?)']*13),[list(col) for col in zip(*records)])
    return peak
def run(db,td):
    pins=load(db)
    f=Y/'复验.json'
    check(sha(f)=='825b3fdb27ff71bb15ec3ce0d64e7d463c46cf775eb45600f1b47818be31e784',f)
    pins[str(f)]=sha(f)
    for n,h in read(f)['files'].items():
        check(sha(Y/n)==h,n)
        pins[str(Y/n)]=h
    db.read_parquet(str(Y/'一日延迟逐股.parquet')).create_view('y')
    q=db.execute
    q("""create temp table source as with bars as (
        select ticker,date::date dt,open::double op,close::double closing from stocks)
        select y.lane,y.d,y.sid,coalesce(y.ret is not null,false) valid0, y.new_price is not null valid1,
          a.op e1,b.op x1,a.closing c1,b.closing c2,h.op e2,i.op x2
          from y join frozen f on y.lane=f.lane and y.d=f.d and y.sid=f.sid and y.ticker=f.ticker and f.scored
          left join bars a on a.ticker=y.ticker and a.dt=y.en
          left join bars b on b.ticker=y.ticker and b.dt=y.ex
          left join bars h on h.ticker=y.ticker and h.dt=y.start2 and y.end2 is not null
          left join bars i on i.ticker=y.ticker and i.dt=y.end2""")
    check(q("""select count(*),countif((s.e1 is distinct from y.op1 or s.x1 is distinct from y.op2
        or s.c1 is distinct from y.c1 or s.c2 is distinct from y.c2 or s.e2 is distinct from y.a or s.x2 is distinct from y.b)
        or (valid0 and (abs((s.x1-s.e1)/s.e1-ret)>1e-10 or abs((s.x1-s.c1)/s.c1-late_entry)>1e-10 or
          abs((s.c2-s.c1)/s.c1-late)>1e-10)) or (valid1 and abs((s.x2-s.e2)/s.e2-new_price)>1e-10))
       from source s join y using(lane,d,sid)""").fetchall()==[(2490063,0)],'raw alignment')
    peak=compare(db)
    q("""create temp table analysis as with exploded as (
        select d,sid,method,pos,scored_n n,ret,extra,new_price,new_extra,late_entry,late,outcome
        from y unpivot(pos for method in (cm,cg,eq,up_r,down_r)) where end2 is not null),
      active as (select *,if(scope='top20',20,(n+4)//5) k,(pos<=k) pick,if(pick,1./k,0.)-1./n wt
        from exploded cross join (values ('top20'),('fifth')) s(scope))
      select method,scope,d,max(n) n,max(k) k,count(*) n_all,countif(pick) k_all,countif(new_price is null) miss,
        countif(pick and new_price is null) miss_top,countif(new_price is not null and new_extra is null) cash_pending,
        countif(ret is not null and new_price is null) lost,countif(pick and ret is not null and new_price is null) lost_top,
        fsum(if(new_price is null,abs(wt),0.)) unresolved,
        fsum(if(pick,(ret-late)/k,0.))-fsum((ret-late)/n) check_close,
        fsum(if(pick,(ret-late_entry)/k,0.))-fsum((ret-late_entry)/n) check_buy,
        fsum(wt*new_price) new_px,fsum(wt*new_extra) new_cash,
        fsum(if(new_price is not null,wt*ret,0.)) matched_old_px,
        fsum(if(new_price is null,wt*ret,0.)) displaced_px,
        fsum(wt*(new_price-ret)) paired_move,
        fsum(if(new_price is not null and new_extra is not null and extra is not null,
                wt*(new_price+new_extra-ret-extra),0.)) matched_move,
        fsum(if(ret>=.5 and new_price is not null,wt*(new_price-ret),0.)) large_move
       from active group by 1,2,3""")
    q("""create temp table metrics as select a.*,t.* exclude(method,scope,d),p.orig,p.orig_px,p.late_both,p.orig_low,p.orig_high,
      new_px+new_cash delayed,delayed-p.orig change_total,delayed-p.orig-matched_move coverage_effect,
      p.close_px,p.entry_px,p.gaps,p.gaps_top
      from analysis a join bounds t using(method,scope,d) join prior p using(method,scope,d)""")
    check(q("""select count(*),countif((n=n_all and k=k_all and abs(check_close-orig_px+close_px)<1e-10
          and abs(check_buy-orig_px+entry_px)<1e-10 and miss=gaps+lost and miss_top=gaps_top+lost_top
          and abs(matched_old_px+displaced_px-orig_px)<1e-10 and abs(new_px-matched_old_px-paired_move)<1e-10
          and s_lo<=s_hi+1e-10 and b_lo<=b_hi+1e-10 and s_lo_open<=s_lo+1e-10 and s_hi<=s_hi_open+1e-10) is not true)
          from metrics""").fetchall()==[(6448,0)],'common keys')
    q("""create temp table aggregate0 as select method,scope,segment,bps,count(*) periods,
       sum(lost_top) new_gaps_top,sum(miss_top) unresolved_top,sum(miss) unresolved_pool,avg(unresolved)*100 unresolved_pct,
       countif(miss=0) complete,countif(miss=0 and new_px>0) complete_wins,
       avg(orig_px)*100 original_price,avg(matched_old_px)*100 paired_price,avg(new_px)*100 delayed_price,
       avg(paired_move)*100 price_move,avg(large_move)*100 large_move,
       avg(orig)*100 gross0,avg(delayed)*100 gross1,avg(matched_move)*100 paired_move,avg(coverage_effect)*100 coverage,
       avg(orig-bps/10000.*orig_high)*100 orig_lo,avg(orig-bps/10000.*orig_low)*100 orig_hi,
       avg(delayed-bps/10000.*(s_hi-b_lo))*100 delay_lo,avg(delayed-bps/10000.*(s_lo-b_hi))*100 delay_hi,
       avg(delayed-bps/10000.*s_hi)*100 free_lo,avg(delayed-bps/10000.*s_lo)*100 free_hi,
       avg(delayed-bps/10000.*(s_hi_open-b_lo_open))*100 wide_lo,
       avg(delayed-bps/10000.*(s_lo_open-b_hi_open))*100 wide_hi
       from metrics cross join (values (0),(5),(10),(25),(50)) b(bps)
       cross join lateral (values ('all'),(if(seq2*2<=total2,'first','last')),(year(d)::varchar)) a(segment)
       group by 1,2,3,4""")
    check(q("""select count(*),countif(abs(gross1-gross0-paired_move-coverage)>1e-9 or delay_lo>delay_hi+1e-9
          or delay_lo<wide_lo-1e-9 or delay_hi>wide_hi+1e-9) from aggregate0""").fetchall()==[(450,0)],'fee summaries')
    for table,n in [('metrics','逐期延迟贡献'),('aggregate0','延迟对照')]:
        q('copy (select * from '+table+' order by all) to ? (format csv,header)',[str(td/(n+'.csv'))])
    return pins,dict(shifted_periods=6448,verification=6452,peak_drift=peak,price_keys=2490063)
if __name__=='__main__':
    guard(OUT,4<<30)
    with external_output_lock(M/'V4.0.lock'),connect() as db:
        if not OUT.exists():
            with TemporaryDirectory(dir=X) as tmp:
                td=Path(tmp)
                pins,stats=run(db,td)
                (td/CODE.name).write_bytes(CODE.read_bytes())
                write(td/'复验.json',dict(at=now(),pins=pins,stats=stats,grade='C',formal=False,
                   note=NOTE,files={p.name:sha(p) for p in td.iterdir()}))
                guard(OUT)
                td.rename(OUT)
        doc=read(OUT/'复验.json')
        check(all(sha(OUT/k)==h for k,h in doc['files'].items()) and all(sha(Path(k))==h for k,h in doc['pins'].items()),'readback')
        print(OUT,sha(OUT/'复验.json'),doc['stats'])

