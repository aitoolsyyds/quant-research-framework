"""Independent SQL verification using the following session's targets and direct turnover shortfall."""
from pathlib import Path
from tempfile import TemporaryDirectory
from statistics import fmean
from collections import defaultdict
from math import fsum
from returns_v40 import M,guard,check,external_output_lock,connect,read,write,now,sha
from gp_months_v40 import X,bind,save,rows
from short_pair_v40 import OUT as S
from short_reprice_v40 import OUT as N
from jump_six_v40 import OUT as J
CODE=Path(__file__).resolve()
OUT=X/('短线价差独立核对-'+sha(CODE)[:12])
NOTE='独立按日重建实际目标缺额和权重边界，按同一证券相同起止日核对原时点与延迟时点，按完整持有期价格比归因，替代4fa30aa15b36的开盘影响表。保留原费率假设及未核缺口。'
def run(db,td):
    pins={}
    bind(pins,S,'7bc4ef4855a4b5f3d89b8aef06c017c6059506349e24662c92a273abfb891a18','短线同码两端.parquet')
    bind(pins,N,'4b3ed97984e9a4c03919463fc62d8eda893cf91a1e5523e816368f95b5a78d9f','重算逐日.csv','短线费用情景.csv')
    bind(pins,J,'c87ece9121976c9cd89c79b862170c95a154830cba9a85747df7eb0cf3a9d95c','六次大涨.csv')
    db.read_parquet(str(S/'短线同码两端.parquet')).create_view('s')
    q=db.execute
    q("""create temp table z as with j as (select a.t,a.d,a.dt1,a.dt2,a.sid,a.ticker,a.n,a.up_r,a.down_r,
        if(a.r is null,null,a.y/a.x-1) px,a.cash,if(a.flag='match',a.k2/a.k1-1,px) alt,
        if(a.flag='match',a.x*(1/a.k1-1/a.x)*a.y/a.x,null) entry_effect,
        if(a.flag='match',(a.k2-a.y)/a.k1,null) exit_effect,
        b.n n2,b.up_r u2,b.down_r v2 from s a left join s b on a.t=b.t and a.sid=b.sid and a.dt2=b.dt1)
        select *,1+alt+cash wealth from j""")
    check(q('select count(*),countif(abs(alt-px-entry_effect-exit_effect)>1e-8) from z').fetchone()==(4921078,0),'session join')
    prices={}
    rmap={}
    for m,rank,rank2 in [('pool','n','n2'),('up_r','up_r','u2'),('down_r','down_r','v2')]:
        for scope,denom,tar in ([('pool','n','n2')] if m=='pool' else [('top20','20','20'),('fifth','ceil(n/5)','ceil(n2/5)')]):
            tag=(m,scope)
            q(f"""create or replace temp table part as select t,d,dt2,wealth,px,alt,cash,
                coalesce({rank2}<={tar},false) keep_it from z where {rank}<={denom}""")
            q(f"""create or replace temp table g as select t,d,dt2,fsum(wealth) known,
                countif(wealth is null) lost,countif(wealth is null and keep_it) same,
                countif(keep_it) inside,fsum(px)/count(*)*100 p,fsum(cash)/count(*)*100 c,
                fsum(alt-px)/count(*)*100 diff from part group by t,d,dt2""")
            data=q(f"""with stage as (select *,lead(d) over (partition by t order by d) next_d,
                  lead(count_target) over (partition by t order by d) target from
                  (select *, (select count(*) from part x where x.t=g.t and x.d=g.d) count_target from g)),
              a as (select *,2*lost/(known+2*lost) lim,least(lim,same/target) fav from stage)
              select a.t,a.d,a.next_d,a.p,a.c,a.diff,
                2*((a.target-a.inside+a.same)/a.target-a.fav+
                   sum(if(b.keep_it and b.wealth is not null,greatest(0.,1/a.target-b.wealth*(1-a.fav)/a.known),0.))),
                2*greatest(1-a.inside/a.target+a.same/a.target+
                     sum(if(b.keep_it and b.wealth is not null,greatest(0.,1/a.target-b.wealth/a.known),0.)),
                     1-a.inside/a.target+a.same/a.target-if(a.same=a.lost,least(1/a.target,a.lim),0.)+
                     sum(if(b.keep_it and b.wealth is not null,greatest(0.,1/a.target-b.wealth/(a.known+2*a.lost)),0.)))
              from a join part b using(t,d) group by a.t,a.d,a.next_d,a.p,a.c,a.diff,a.target,a.inside,a.same,a.fav,a.lost,a.lim
              order by a.t,a.d""").fetchall()
            check(len(data)==3014,'clock')
            for t,d,nxt,p,c,diff,lo,hi in data:
                prices[tag,t,str(d)]=(p,c,diff)
                if nxt:rmap[tag,t,str(nxt)]=(lo,hi)
    groups=defaultdict(list)
    maxerr=0.
    for r in rows(N/'重算逐日.csv'):
        tag=(r['method'],r['scope'])
        t,d,j=int(r['shift']),r['d'],int(r['seq'])
        groups[tag,t].append(r)
        for i,key in enumerate(['px','cash','change']):
            actual=prices[tag,t,d][i]-prices[('pool','pool'),t,d][i]
            maxerr=max(maxerr,abs(actual-float(r[key])))
        for side,g in [('top',tag),('pool',('pool','pool'))]:
            for i,b in enumerate(['lo','hi']):
                val=1 if j==1 else rmap[g,t,d][i]+int(j==1507)
                maxerr=max(maxerr,abs(val-float(r[side+'_'+b])))
    check(maxerr<1e-9,'weights '+str(maxerr))
    # Paired returns are invariant to either vendor's stock unit. Individual price legs are not.
    changes=[]
    for m in ('down_r','up_r'):
        q(f"""create or replace temp table periods as select t,ticker,sid,d,dt1,dt2,{m} pos,n,x,y,k1,k2,
          (k2/k1-y/x) gap,(if({m}<=20,0.05,0.)-1/n)*100/1507 w,gap*w effect
          from s where flag='match' """)
        check(q("""select count(*) from periods where abs(gap-((k2*100/k1/100)-(y*2/(2*x))))>1e-10""").fetchone()==(0,),'units')
        for t,tot,paired,selected,large in q("""select t,fsum(effect),count(*),countif(pos<=20),countif(abs(gap)>.05 and pos<=20)
              from periods group by t order by t""").fetchall():
            check(abs(tot-fmean(float(r['change']) for r in groups[(m,'top20'),t]))<1e-10,'attribution')
            changes.append(dict(method=m,t=t,paired=paired,selected=selected,large=large,change=tot))
        q(f"""copy (with ranks as (
              select *,row_number() over(partition by t order by abs(effect) desc,dt1,sid) rn from periods),
              top as (select * from ranks where rn<=25)
              select a.*,b.pos other_clock_rank,b.effect other_clock_effect,
                p.effect prev_effect,f.effect next_effect
              from top a left join periods b on b.t<>a.t and a.sid=b.sid and a.dt1=b.dt1 and a.dt2=b.dt2
              left join periods p on p.t=a.t and a.sid=p.sid and a.dt1=p.dt2
              left join periods f on f.t=a.t and a.sid=f.sid and a.dt2=f.dt1
              order by a.t,a.rn) to ? (format csv,header)""",[str(td/(m+'持有期影响.csv'))])
        check(len(rows(td/(m+'持有期影响.csv')))==50,'ranked windows')
    save(td/'期间对照.csv',changes)
    six=rows(J/'六次大涨.csv')
    top=q("""select ticker,dt1,dt2,alt,entry_effect from z where t=0 and down_r<=20 order by px desc limit 6""").fetchall()
    check([(s,str(a),str(b)) for s,a,b,_,_ in top]==[(r['ticker'],r['en'],r['ex']) for r in six],'jump')
    sensitivity=[]
    for size in [0,5,6]:
        cut=fsum(r[3] for r in top if size==6 or (size==5 and r[4] is None))*5/1507
        for x in rows(N/'短线费用情景.csv'):
            if (x['method'],x['scope'],x['shift'],x['segment'],x['baseline'])==('down_r','top20','0','all','both'):
                sensitivity.append(dict(single_out=size,isolated_pp=cut,lo=float(x['other25_pp_lo'])-cut,hi=float(x['other25_pp_hi'])-cut))
    save(td/'六次大涨与换价.csv',sensitivity)
    check(len(groups)==8 and all(len(v)==1507 for v in groups.values()),'all days')
    return pins,dict(daily=sum(map(len,groups.values())),max_error=maxerr,six=sensitivity)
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

