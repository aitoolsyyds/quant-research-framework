"""Reconcile every monthly component of the delayed GP fifth. No selection or reranking."""
from pathlib import Path
from tempfile import TemporaryDirectory
from math import fsum,isclose
from statistics import fmean
from collections import defaultdict
from returns_v40 import M,guard,check,external_output_lock,connect,read,write,now,sha,inputs
from fee_match_v40 import OUT as C,P,Y,X,rows,save
from long_common_v40 import OUT as U
from gp_event_bounds_v40 import OUT as G
from gp_exchange_v40 import OUT as E
from fee_rights_report_v40 import OUT as R
CODE=Path(__file__).resolve()
OUT=X/('盈利组关键月份-'+sha(CODE)[:12])
PEER=Path('/Volumes/量化研究数据/计算结果/05_数据与运行支撑/研究工作台/长线月份集中度-e6b2fe20751b.json')
NOTE='长线原分母与冻结名次，延后一天的前20%探索组。两倍上限只用于估费。事后贡献拆解不产生可交易名单。'
def bind(pins,folder,h,*names):
    p=folder/'复验.json'
    check(sha(p)==h and not read(p)['formal'],p)
    pins[str(p)]=h
    for name in names:
        v=read(p)['files'][name]
        check(sha(folder/name)==v,name)
        pins[str(folder/name)]=v
def run(db,td):
    pins=inputs(db)
    db.fetchall()
    bind(pins,C,'bd919be267dd9b274533db5ce8f6714d139421810fdc641e7227e0afb8845419','同窗费用复算.csv')
    bind(pins,P,'b788a3dce9f09087e52c37294d3b88b12907363fa430c044e74c582f22edb63b','逐期卖出拆分.csv')
    bind(pins,Y,'825b3fdb27ff71bb15ec3ce0d64e7d463c46cf775eb45600f1b47818be31e784','一日延迟逐股.parquet')
    bind(pins,U,'9bbffa6668cbda007ef803b53dfe3681b657b4accbec699ab4a9a3d31b96a8e8','同池键与证据.parquet')
    bind(pins,G,'3488cf66252c7759cc74d366c470b6ece922917fefda279104f063d6cdc2dbf5','逐股情景.csv')
    bind(pins,E,'c040f1c9a3eeed09119f3393d621d21757f9bcd8ceca8a72039f33869a36264d','剩余132项.csv')
    bind(pins,R,'40665b78bd162e9c6dff12a131f24ac71c3eafb34e227470a1de3f1b49268792','剩余125项.csv')
    check(sha(PEER)=='e6b2fe20751be2f5345f2af7be7561b26903d999d708e4b7d1cdc8e4796dd18f','peer')
    pins[str(PEER)]=sha(PEER)
    db.read_parquet(str(Y/'一日延迟逐股.parquet')).create_view('y')
    db.read_parquet(str(U/'同池键与证据.parquet')).create_view('u')
    q=db.execute
    q("""create temp table members as with a as (
        select y.d,y.sid,y.ticker,y.cg,y.scored_n n,(y.scored_n+4)//5 k,y.cg<=k pick,y.start2,y.end2,
          y.a,y.b,y.va,y.vb,y.new_price px,y.new_extra inc,y.outcome,y.cash_pending,
          u.adv20,u.tier,u.cik,u.accession,u.accepted,u.cutoff,u.anchor,u.identity_hint,
          p.cg=y.cg and u.cg=y.cg and u.scored_n=y.scored_n and u.accepted<=u.cutoff and u.cutoff<y.start2
          and y.start2<y.end2 and y.end2<=date '2020-12-31' as ok
        from y join u using(d,sid,ticker) join pool p using(lane,d,sid,ticker) where y.lane='long')
       select *,if(pick,1./k,0.)-1./n wt,100*wt*px px_pp,100*wt*inc inc_pp,
        if(pick,100*px/k,null) selected_pp,100*px/n pool_pp,
        case when cg<=20 then 'fixed20' when pick then 'extended' else 'outside' end cohort from a""")
    check(q("""select count(*),count(distinct(d,sid)),countif(ok is not true),countif(px is null),
        countif(px is not null and inc is null),countif(px is not null and
        (abs(px-(b-a)/a)>1e-10 or va<=0 or vb<=0)) from members""").fetchone()==(27698,27698,0,350,3,0),'key/time')
    check(not q("""select d from members group by d having min(n)<>count(*) or max(n)<>count(*) or
        countif(pick)<>max(k) or abs(fsum(wt))>1e-10 or countif(cg<=20)<>20""").fetchall(),'weights')
    prior={(r['d'],r['sid']):float(r['effect_pp'])*70 for r in rows(G/'逐股情景.csv') if r['trial']}
    for r in rows(E/'剩余132项.csv'):
        if r['right_price']:
            key=r['d'],r['sid']
            check(key not in prior,'repeat claim')
            prior[key]=float(r['delta_pp'])*70
    missing={(r['d'],r['sid']) for r in rows(R/'剩余125项.csv')}
    check(len(prior)==225 and len(missing)==125 and
       set(prior)|missing==set(q('select d::varchar,sid from members where px is null').fetchall()),'scenarios')
    cur=q("""select d::varchar as sig,min(start2)::varchar en,min(end2)::varchar ex,min(n) n,min(k) k,
          countif(px is null) gaps,countif(pick and px is null) missing_picks,
          countif(px is not null and inc is null) cash_gaps,
          fsum(selected_pp) sel_price,fsum(pool_pp) pool_price,fsum(px_pp) price,
          fsum(inc_pp) cash,fsum(px_pp) filter(pick and px>0) positive_pick,
          fsum(px_pp) filter(pick and px<0) negative_pick,
          fsum(px_pp) filter(not pick and px>0) outside_up,
          fsum(px_pp) filter(not pick and px<0) outside_down,
          fsum(px_pp) filter(cg<=20) fixed20,fsum(px_pp) filter(pick and cg>20) extension,
          fsum(px_pp) filter(tier='low') low_adv,
          fsum(px_pp) filter(tier='higher') high_adv
          from members group by d order by d""")
    names=[x[0] for x in cur.description]
    data=[dict(zip(names,row)) for row in cur.fetchall()]
    def filt(r):
        return r['method']=='cg' and r['scope']=='fifth' and r['shift']=='1' and r['cap']=='stress'
    fees={r['d']:r for r in rows(P/'逐期卖出拆分.csv') if filt(r)}
    check(len(data)==len(fees)==70,'periods')
    for z in data:
        d=z['sig']
        f=fees[d]
        check(abs(z['price']+z['cash']-float(f['gross_pp']))<1e-9 and f['en']==z['en'] and f['ex']==z['ex'],'gross')
        for comp in [z['sel_price']-z['pool_price'],z['low_adv']+z['high_adv'],fsum((z[k] or 0) for k in
                ['positive_pick','negative_pick','outside_up','outside_down'])]:
            check(abs(comp-z['price'])<1e-9,'decomposition')
        z['trial_pp']=fsum(v for (dt,_),v in prior.items() if dt==d)
        z['no_trial']=sum(dt==d for dt,_ in missing)
        for b,h in [('lo','hi'),('hi','lo')]:
            def charge(s,e):return .25*float(f[s+'_turn_'+e])+float(f[s+'_fee_'+e])
            z['free_pool_'+b]=z['price']+z['cash']-charge('top',h)
            z['both_'+b]=z['free_pool_'+b]+charge('pool',b)
    out=[]
    for peer in read(PEER)['results']:
        if not filt(peer):continue
        for side in ('lo','hi'):
            base=peer['baseline']
            k=base+'_'+side
            ordered=sorted(data,key=lambda z:-z[k])
            best=ordered[:3]
            check(isclose(fmean(z[k] for z in data),peer[side]['average'],abs_tol=1e-11) and
              isclose(fmean(z[k] for z in ordered[3:]),peer[side]['without_best_three'],abs_tol=1e-11)
              and sum(z[k]>0 for z in data)==peer[side]['wins'],'peer')
            for rank,z in enumerate(ordered,1):z[k+'_rank']=rank
            for tag,sub in [('all',data),('best3',best),('rest',ordered[3:]),('first',data[:35]),('last',data[35:])]:
                out.append(dict(base=base,side=side,part=tag,count=len(sub),avg_pp=fmean(z[k] for z in sub),
                  won=sum(z[k]>0 for z in sub),with_prior_trial=fmean(z[k]+z['trial_pp'] for z in sub),
                  gaps=sum(z['gaps'] for z in sub),open_px=sum(z['no_trial'] for z in sub),cash=sum(z['cash_gaps'] for z in sub)))
    check(len(out)==20,'peer baselines')
    focus=[z for z in data if z['both_lo_rank']<=3]
    check(all((z['both_lo_rank']<=3)==(z['both_hi_rank']<=3) for z in data),'same dates')
    q('create temp table focus(d date)')
    db.executemany('insert into focus values(?)',[(z['sig'],) for z in focus])
    q('copy (select * from members join focus using(d) order by d,cg,sid) to ? (header)',[str(td/'关键月逐股.csv')])
    save(td/'逐月盈亏来源.csv',data)
    save(td/'集中度对照.csv',out)
    return pins,dict(months=70,records=27698,focus=[z['sig'] for z in focus],
         selected=sum(z['k'] for z in focus),n=sum(z['n'] for z in focus),gaps=sum(z['gaps']+z['cash_gaps'] for z in focus))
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

