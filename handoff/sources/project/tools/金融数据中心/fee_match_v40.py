"""Independently price matched windows and measure cost uncertainty from unresolved values."""
from pathlib import Path
from tempfile import TemporaryDirectory
from collections import defaultdict
from statistics import fmean
import math,csv
from returns_v40 import M,guard,check,external_output_lock,connect,read,write,now,sha,METHODS
from fee_room_v40 import OUT as P,X,Y,E,save,rows
from drift_v40 import interval
CODE=Path(__file__).resolve()
OUT=X/('五榜费用复核-'+sha(CODE)[:12])
NOTE='2015–2020，固定原名单，仅开发段。未核持仓总值上限仅用于估计费用，未对未核收益赋值。不是券商账单或可实现回报。'
def run(db,td):
    pins={}
    for root,h,names in [(P,'b788a3dce9f09087e52c37294d3b88b12907363fa430c044e74c582f22edb63b', ['逐期卖出拆分.csv','五榜剩余费用空间.csv','卖出费率.csv']),
         (E,'c040f1c9a3eeed09119f3393d621d21757f9bcd8ceca8a72039f33869a36264d',['入选28项.csv','剩余132项.csv']),
         (Y,'825b3fdb27ff71bb15ec3ce0d64e7d463c46cf775eb45600f1b47818be31e784',['一日延迟逐股.parquet'])]:
        doc=root/'复验.json'
        check(sha(doc)==h and not read(doc)['formal'],doc)
        pins[str(doc)]=h
        for n in names:
            p=root/n
            check(sha(p)==read(doc)['files'][n],p)
            pins[str(p)]=sha(p)
    pins[str(Path(__file__).with_name('drift_v40.py'))]=sha(Path(__file__).with_name('drift_v40.py'))
    periods=rows(P/'逐期卖出拆分.csv')
    agg=rows(P/'五榜剩余费用空间.csv')
    sched=rows(P/'卖出费率.csv')
    def charge(day):
        return next(float(s['usd_per_million']) for s in reversed(sched) if s['from_in_scope']<=day)
    by=defaultdict(list)
    for z in periods:
        check(float(z['ppm_trade'])==charge(z['en']) and float(z['ppm_exit'])==charge(z['ex']),'rate')
        for sd in ['top','pool']:
            for b in ['lo','hi']:
                sell=float(z[sd+'_sell_'+b])
                terminal=int(z['seq']==z['total'])
                expected=(sell-terminal)*charge(z['en'])+terminal*charge(z['ex'])
                check(abs(expected-10000*float(z[sd+'_trade_fee_'+b]))<1e-8,'trade ref')
        if int(z['seq'])<=1507:
            by[z['method'],z['scope'],z['shift'],z['cap']].append(z)
    ref={(r['method'],r['scope'],r['shift'],r['cap'],r['baseline']):r for r in agg if r['segment']=='all'}
    output=[]
    for key,a in sorted(by.items()):
        m,s,t,c=key
        n=70 if m in ['cm','cg','eq'] else 1507
        check(len(a)==n and len({r['d'] for r in a})==n and
              [r['d'] for r in a]==[r['d'] for r in by[m,s,'1',c]],'date match')
        for benchmark in ['both','free_pool']:
            for tag,sub in [('all',a),('first',a[:n//2]),('last',a[n//2:])]:
                record=dict(method=m,scope=s,shift=t,cap=c,baseline=benchmark,segment=tag,periods=len(sub),
                    known_pp=fmean(float(r['gross_pp']) for r in sub))
                for b,other in [('lo','hi'),('hi','lo')]:
                    def component(z,side,end):
                        terminal=int(z['seq']==z['total'])
                        exit_trade=int(int(z['seq'])==n)
                        reb=(float(z[side+'_turn_'+end])-terminal-int(z['seq']=='1'))/2
                        fee=(reb*float(z['ppm_'+end])+exit_trade*charge(z['ex']))/10000
                        return 2*reb+int(z['seq']=='1')+exit_trade,fee
                    turns=[]; fees=[]
                    for z in sub:
                        tr,fee=component(z,'top',other)
                        pb,pf=component(z,'pool',b) if benchmark=='both' else (0.,0.)
                        turns.append(tr-pb);fees.append(fee-pf)
                    rate=fmean(turns)
                    net=record['known_pp']-fmean(fees)
                    record['reference_pp_'+b]=fmean(fees)
                    record['other25_pp_'+b]=net-rate*.25
                    record['doubled_pp_'+b]=net-rate*.50-fmean(fees)
                    record['ceiling_bp_'+b]=net*100/rate if net>0 and rate>0 else None
                    if tag=='all' and (n==70 or t=='1'):
                        for field,orig in [('other25_pp_','other25_'),('doubled_pp_','double_other25_')]:
                            check(abs(record[field+b]-float(ref[key+(benchmark,)][orig+b]))<1e-9,'replication')
                output.append(record)
    check(len(output)==240,'matched')
    save(td/'同窗费用复算.csv',output)
    db.read_parquet(str(Y/'一日延迟逐股.parquet')).create_view('panel')
    values=defaultdict(list)
    for d,sid,cg,n,r,r2 in db.execute("""select d,sid,cg,scored_n,1+ret+extra,1+new_price+new_extra
        from panel where lane='long' order by d,sid""").fetchall():
        values[str(d)].append((sid,cg,n,r,r2))
    sensitivity=[]
    for t in ['0','1']:
        windows=[]
        prior=base=None
        for z in by['cg','fifth',t,'stress']:
            group=values[z['d']]
            current={r[0]:r[3+int(t)] for r in group}
            selected={r[0]:r[3+int(t)] for r in group if r[1]<=(r[2]+4)//5}
            check(len(selected)==math.ceil(len(current)/5) and len(current)==group[0][2],'rank')
            windows.append((prior,selected,base,current,z))
            prior,base=selected,current
        def test(cap):
            r=dict(shift=t,multiple=cap if cap is not None else 'unbounded')
            sums=defaultdict(list)
            for prior,selected,base,current,z in windows:
                end=int(z['seq']=='70')
                for sd,before,after in [('top',prior,selected),('pool',base,current)]:
                    lo,hi,_=interval(before,after.keys(),cap)
                    for suffix,num in [('lo',lo),('hi',hi)]:
                        if cap in (None,2):
                            source=by['cg','fifth',t,'open' if cap is None else 'stress'][int(z['seq'])-1]
                            check(abs(num+end-float(source[sd+'_turn_'+suffix]))<1e-9,'rebuild')
                        sums[sd+'_'+suffix].append(num+end)
                sums['gross'].append(float(z['gross_pp']))
            for b,h in [('lo','hi'),('hi','lo')]:
                st=fmean(sums['top_'+h])
                cost=fmean(sums['pool_'+b])
                r['expense_both_pp_'+b]=fmean(sums['gross'])-.50*(st-cost)
                r['expense_top_only_pp_'+b]=fmean(sums['gross'])-.50*st
                r['top_turn_'+b]=fmean(sums['top_'+b])
            return r
        for cap in [1,2,3,4,5,10,20,50,100,None]:
            sensitivity.append(test(cap))
        limits=[]
        for metric in ['expense_top_only_pp_lo','expense_both_pp_lo']:
            left,right=2,2048
            check(test(left)[metric]>0 and test(right)[metric]<0,'bracket')
            for _ in range(22):
                mid=(left+right)/2
                if test(mid)[metric]>0:left=mid
                else:right=mid
            limits.append((metric,left,right))
        save(td/('换手临界值-'+t+'.csv'),[dict(bound=m,low=lo,high=hi) for m,lo,hi in limits])
    save(td/'未核持仓估值敏感度.csv',sensitivity)
    print([(r['shift'],r['multiple'],round(r['expense_top_only_pp_lo'],4),round(r['expense_both_pp_lo'],4)) for r in sensitivity])
    return pins,dict(dates=1507,months=70,matched_rows=len(output),trade_charge_checks=len(periods)*4,sensitivity=len(sensitivity))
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

