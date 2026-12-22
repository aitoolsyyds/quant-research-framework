"""C diagnostic. Same signals, same two dates, same unpriced weights, alternate timestamp only."""
import csv, math
from itertools import groupby
from pathlib import Path
from tempfile import TemporaryDirectory
from returns_v40 import M,guard,check,external_output_lock,connect,read,write,now,sha,METHODS
from stress_all_v40 import prepare,OUT as S, D as CASH,X
from drift_v40 import interval,OUT as D,CODE as DCODE
CODE=Path(__file__).resolve()
OUT=X/('开盘与收盘-'+sha(CODE)[:12])
NOTE='原榜不变。主钟为开盘至开盘。入场日收盘至原终点开盘仅拆解入场，非连续持仓。两端收盘保持相邻换仓，重新核算股价漂移和换手。缺价和权益未核留原分母。非实际成交。'
def panel(db,pins,td):
    for folder,digest in [(D,'4649fb7d189296cca42acebb56d6314880a4aa0d08159a33b55ac79cc9e3519f'),
        (S,'b5a6f63cca05022b6da04ed48abffbcbc36620ba517c507a13e55010bf2f4b93')]:
        p=folder/'复验.json'
        check(sha(p)==digest and all(sha(folder/k)==v for k,v in read(p)['files'].items()),p)
        pins[str(p)]=digest
    check(sha(DCODE)==read(D/'复验.json')['files'][DCODE.name],'drift code')
    pins[str(DCODE)]=sha(DCODE)
    db.read_csv(str(CASH/'逐笔分红.csv')).create_view('cash')
    db.read_csv(str(S/'逐期压力.csv')).create_view('prior')
    db.read_csv(str(D/'逐期权重漂移.csv')).create_view('turns')
    q=db.execute
    check(q("""with t as (select en,lag(ex) over(partition by lane order by d) prev from w)
        select count(*),countif(en<>prev) from t""").fetchall()==[(1578,0)],'clocks')
    q("""create temp table flows as select lane,d,sid, count(*) divs_n,
       case when countif(rule not in ('EXIT_CASH','REINVEST'))=0 then
       product(if(rule='REINVEST',1+amount/exday_close,1)) end factor,
       sum(if(rule='EXIT_CASH',amount,0)) exit_cash from cash group by 1,2,3""")
    q("""create temp table endpoints as select s.*,p.ticker,p.en,p.ex,p.status,p.op1,p.op2,p.events,
        p.vol1,p.vol2,p.price_r is null and s.ret is not null sic_only,
        a.close::double c1,b.close::double c2,coalesce(f.divs_n,0) divs_n,
        if(f.divs_n is null,1,f.factor) factor,coalesce(f.exit_cash,0) exit_cash,
        a.close::double between a.low::double and a.high::double and b.close::double between b.low::double and b.high::double clean
       from src s join panel p using(lane,d,sid) left join flows f using(lane,d,sid)
       left join stocks a on a.ticker=p.ticker and a.date::date=p.en
       left join stocks b on b.ticker=p.ticker and b.date::date=p.ex""")
    check(q("""select count(*),count(distinct(lane,d,sid)),count(ret),countif(div_due<>(divs_n>0)),
       countif(ret is not null and (clean and isfinite(c1+c2) and least(c1,c2,vol1,vol2)>0 and
       op1>0 and op2>0 and abs(ret-(op2-op1)/op1)<1e-11 and year(ex)<=2020) is not true),
       countif((extra is null)<>(factor is null) or abs(extra-(factor*(op2+exit_cash)-op2)/op1)>1e-10)
       from endpoints""").fetchall()==[(2490063,2490063,2467942,0,0,0)],'pair coverage')
    q("""create temp table paired as select * exclude(clean),
        case when ret is not null then op2/c1-1 end late_entry,
        case when ret is not null then c2/c1-1 end late,
        case when ret is not null then (factor*(op2+exit_cash)-op2)/c1 end late_entry_extra,
        case when ret is not null then (factor*(c2+exit_cash)-c2)/c1 end late_extra,
        case when ret is not null then (c1-op1)/op1 end first_session,
        case when ret is not null then (c2-op2)/c1 end final_effect
        from endpoints""")
    check(q("""select countif((ret is null)<>(late is null) or abs(late-late_entry-final_effect)>1e-10
       or abs(ret-late_entry-first_session*(1+late_entry))>1e-10) from paired""").fetchall()==[(0,)],'decomposition')
    q("copy (select * from paired order by lane,d,sid) to ? (format parquet,compression zstd)",[str(td/'逐股双时点.parquet')])
    q("""create temp table returns_by_period as with ranks as (
       select lane,d,sid,ret,extra,late_entry,late_entry_extra,late,late_extra,first_session,final_effect,method,pos,
          count(*) over(partition by lane,d,method) n
       from paired unpivot(pos for method in (cm,cg,eq,up_r,down_r))),
       x as (select *,if(scope='top20',20,(n+4)//5) k,if(pos<=k,1./k,0.)-1./n wt
        from ranks cross join (values ('top20'),('fifth')) a(scope))
       select method,scope,d,max(n) n,max(k) k,countif(ret is null) gaps,countif(pos<=k and ret is null) gaps_top,
       countif(ret is not null and late_extra is null) missing_cash,countif(pos<=k and ret is not null and late_extra is null) missing_cash_top,
       fsum(wt*ret) orig_px,fsum(wt*extra) orig_cash,fsum(wt*late_entry) entry_px,
       fsum(wt*late_entry_extra) entry_cash,fsum(wt*late) close_px,fsum(wt*late_extra) close_cash,
       fsum(wt*first_session) first_px,fsum(wt*final_effect) final_effect,
       fsum(if(pos<=k,late/k,0.)) late_selected,fsum(late/n) late_pool,
       fsum(if(ret is null,abs(wt),0.)) abs_missing,
       fsum(if(ret>=.50,wt*ret,0.)) original_jumps,
       fsum(if(ret>=.50,wt*late,0.)) same_jumps_late,
       fsum(if(ret>=.50,wt*late_entry,0.)) same_jumps_entry
       from x group by 1,2,3""")
    check(q("""select count(*),countif((r.gaps=p.miss_pool and r.gaps_top=p.miss_top and r.n=p.n and r.k=p.k
       and r.missing_cash=p.unknown_div_pool and r.missing_cash_top=p.unknown_div_top
       and abs(r.orig_px-p.price_diff)<1e-10 and abs(r.orig_cash-p.cash_diff)<1e-10
       and abs(r.close_px-r.entry_px-r.final_effect)<1e-10 and abs(r.close_px-r.late_selected+r.late_pool)<1e-10) is not true)
       from returns_by_period r full join prior p using(method,scope,d)""").fetchall()==[(6452,0)],'original gross')
    print('6452 joined',flush=True)
def reprice(db):
    previous={}
    records=[]
    def bounds(key,current,last):
        prior=previous.get(key)
        previous[key]=current
        vals=[]
        for cap in [2,None]:
            lo,hi,num=interval(prior,current.keys(),cap)
            vals.extend([lo+last,hi+last])
        return vals+[num]
    cur=db.execute("""select lane,d,sid,cm,cg,eq,up_r,down_r,1+late+late_extra gross
         from paired order by lane,d,sid""")
    def stream():
        while batch:=cur.fetchmany(32768):yield from batch
    counts={'long':0,'short':0}
    for (lane,d),it in groupby(stream(),key=lambda r:r[:2]):
        counts[lane]+=1
        last=int(counts[lane]==(70 if lane=='long' else 1508))
        group=list(it)
        n=len(group)
        base=bounds(lane,{x[2]:x[8] for x in group},last)
        for i,m in enumerate(METHODS,3):
            if group[0][i] is None:continue
            ordered=sorted(group,key=lambda r:r[i])
            for label,k in [('top20',20),('fifth',(n+4)//5)]:
                names={r[2]:r[8] for r in ordered[:k]}
                check(len(names)==k and ordered[k-1][i]==k,'frozen list')
                records.append([m,label,d]+bounds((m,label),names,last)+base)
    check(len(records)==6452 and counts==dict(long=70,short=1508),'dates')
    q=db.execute
    fields=', '.join(prefix+'_'+name+' double' for prefix in ['sel','base'] for name in ['lo','hi','wide_lo','wide_hi','miss'])
    q(f"create temp table shifted(method varchar,scope varchar,d date,{fields})")
    q("insert into shifted select "+','.join(['unnest(?)']*13),[list(z) for z in zip(*records)])
    q("""create temp table result as select a.*,s.* exclude(method,scope,d),t.seq,t.total,
       orig_px+orig_cash orig,entry_px+entry_cash late_buy,close_px+close_cash late_both,
       t.stress_diff_lo orig_low,t.stress_diff_hi orig_high,
       sel_lo-base_hi close_low,sel_hi-base_lo close_high,sel_wide_lo-base_wide_hi wide_low,sel_wide_hi-base_wide_lo wide_high
       from returns_by_period a join shifted s using(method,scope,d) join turns t using(method,scope,d)""")
    check(q("""select count(*),countif((sel_miss=t.top_unresolved and base_miss=t.pool_unresolved
       and abs(r.orig-t.gross)<1e-10 and wide_low<=close_low+1e-10 and close_low<=close_high+1e-10
       and close_high<=wide_high+1e-10) is not true)
       from result r join turns t using(method,scope,d)""").fetchall()==[(6452,0)],'holdings')
def run(db,td):
    pins=prepare(db)
    q=db.execute
    panel(db,pins,td)
    reprice(db)
    q("""create temp table summary as select method,scope,segment,count(*) periods,
       sum(gaps_top) missing_top,sum(gaps) missing_pool,countif(gaps=0) complete,
       countif(gaps=0 and close_px>0) complete_positive,
       avg(orig_px)*100 orig_px_pp,avg(entry_px)*100 entry_px_pp,avg(close_px)*100 close_px_pp,
       avg(original_jumps)*100 jump_orig_pp,avg(same_jumps_entry)*100 jump_entry_pp,avg(same_jumps_late)*100 jump_both_pp,
       avg(orig)*100 orig_pp,avg(late_buy)*100 entry_pp,avg(late_both)*100 both_pp,
       avg(late_buy-orig)*100 entry_diff,avg(late_both-late_buy)*100 exit_diff,avg(late_both-orig)*100 total_diff,
       avg(abs_missing)*100 missing_pct,avg(sel_lo)*100 gross_lo_pct,avg(sel_hi)*100 gross_hi_pct
       from result cross join lateral (values ('all'),(if(seq*2<=total,'first','last')),(year(d)::varchar)) a(segment)
       group by 1,2,3""")
    q("""create temp table costs as select method,scope,segment,bps,count(*) periods,
       avg(orig-bps/10000.*orig_high)*100 orig_lo,avg(orig-bps/10000.*orig_low)*100 orig_hi,
       avg(late_both-bps/10000.*close_high)*100 late_lo,avg(late_both-bps/10000.*close_low)*100 late_hi,
       avg(late_both-bps/10000.*sel_hi)*100 no_base_lo,avg(late_both-bps/10000.*sel_lo)*100 no_base_hi,
       avg(late_both-bps/10000.*wide_high)*100 wide_lo,avg(late_both-bps/10000.*wide_low)*100 wide_hi
       from result cross join (values (0),(5),(10),(25),(50)) b(bps)
       cross join lateral (values ('all'),(if(seq*2<=total,'first','last')),(year(d)::varchar)) a(segment)
       group by 1,2,3,4""")
    check(q("select count(*),countif(late_lo>late_hi+1e-10 or orig_lo>orig_hi+1e-10 or wide_lo>late_lo+1e-10 or wide_hi<late_hi-1e-10) from costs").fetchall()==[(450,0)],'summary')
    for t,name in [('summary','时点分解'),('costs','时点费用'),('result','逐期时点')]:
        q('copy (select * from '+t+' order by all) to ? (format csv,header)',[str(td/(name+'.csv'))])
    return pins,dict(rows=2490063,paired_prices=2467942,periods=6452,summaries=90,costs=450)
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

