"""Reconstruct per-security trade sizes independently, for all 70 delayed monthly windows."""
from pathlib import Path
from tempfile import TemporaryDirectory
from math import fsum,isclose
from statistics import fmean
from collections import defaultdict
from returns_v40 import M,guard,check,external_output_lock,connect,read,write,now,sha,inputs
from gp_months_v40 import X,U,P,Y,bind,rows,save
from gp_key_rights_v40 import OUT as K
from open_jump_v40 import OUT as A
from verify_returns_v40 import L
CODE=Path(__file__).resolve()
OUT=X/('盈利组成交逐席-'+sha(CODE)[:12])
NOTE='10万美元名义资金，按原权重与估费时两倍假设核最低和最高换仓金额。只用事后整日量检验是否存在压力，不能据此认定开盘成交。'
def run(db,td):
    pins=inputs(db)
    db.fetchall()
    bind(pins,K,'f177b0f2346a77a262e35bb4d906fd8588c0b3dd39891b6d0148be461d1321f0','逐月权益试算.csv','三月及逐年敏感度.csv')
    bind(pins,P,'b788a3dce9f09087e52c37294d3b88b12907363fa430c044e74c582f22edb63b','逐期卖出拆分.csv')
    bind(pins,A,'0f01c855afe21e1f57c8d9b1062324c67a6f2c0d87f8c0b6bfe1b8d244a1c126','逐次交易压力-1.csv')
    bind(pins,U,'9bbffa6668cbda007ef803b53dfe3681b657b4accbec699ab4a9a3d31b96a8e8','同池键与证据.parquet')
    bind(pins,Y,'825b3fdb27ff71bb15ec3ce0d64e7d463c46cf775eb45600f1b47818be31e784','一日延迟逐股.parquet')
    timing=L/'开盘与事件时钟.json'
    check(sha(timing)=='b7f7bc7185f34013c94abaea19326a6f548cf3277c7a92bedf7bea304180e47e','timing')
    pins[str(timing)]=sha(timing)
    files=[]
    for year in range(2015,2021):
        meta=L/str(year)/'核对.json'
        p=meta.parent/'日期证据.parquet'
        check(sha(meta)==read(timing)['parts'][str(year)] and sha(p)==read(meta)['files'][p.name],'quote')
        files.append(str(p))
        pins[str(p)]=sha(p)
        pins[str(meta)]=sha(meta)
    db.read_parquet(files).create_view('refs')
    db.read_parquet(str(Y/'一日延迟逐股.parquet')).create_view('panel')
    db.read_parquet(str(U/'同池键与证据.parquet')).create_view('u')
    q=db.execute
    q("""create temp table quotes as select 'SHARADAR:'||sid sid,d,min(cmp) cmp,max(cmp) mx
          from refs group by 1,2""")
    cur=q("""select p.d::varchar sig,p.sid,p.ticker,p.cg,p.scored_n n,(p.scored_n+4)//5 k,
        p.start2::varchar en,p.end2::varchar ex,p.a,p.b,p.va,p.vb,p.new_price px,p.new_extra inc,
        a.cmp ref_in,b.cmp ref_out,u.adv20,u.tier,u.identity_hint,u.accession,u.accepted,u.cutoff,
        p.outcome from panel p join u on p.d=u.d and p.sid=u.sid and p.ticker=u.ticker
        left join quotes a on p.sid=a.sid and p.start2=a.d and a.cmp=a.mx
        left join quotes b on p.sid=b.sid and p.end2=b.d and b.cmp=b.mx
        where p.lane='long' order by p.d,p.cg""")
    names=[x[0] for x in cur.description]
    groups=defaultdict(dict)
    for row in cur.fetchall():
        r=dict(zip(names,row))
        check(r['sid'] not in groups[r['sig']] and r['accepted']<=r['cutoff'],'signal')
        groups[r['sig']][r['sid']]=r
    check(len(groups)==70 and sum(map(len,groups.values()))==27698,'coverage')
    legs={}
    expected={(r['scope'],r['dt']):r for r in rows(A/'逐次交易压力-1.csv') if r['method']=='cg'}
    for n,scope in [(20,'top20'),(None,'fifth')]:
        last={}
        for d in list(groups)+[None]:
            current={sid:r for sid,r in groups.get(d,{}).items() if r['cg']<=(n or r['k'])}
            dt=next(iter(current.values()))['en'] if current else next(iter(last.values()))['ex']
            check(not last or all(r['ex']==dt for r in last.values()),'consecutive clocks')
            end={sid:1+r['px']+r['inc'] for sid,r in last.items() if r['px'] is not None and r['inc'] is not None}
            total=fsum(end.values())
            upper=total+2*(len(last)-len(end))
            demand=[]
            for sid in set(current)|set(last):
                goal=1/len(current) if sid in current else 0.
                if sid in end:lo,hi=end[sid]/upper,end[sid]/total
                elif sid in last:lo,hi=0.,(upper-total)/upper
                else:lo=hi=0.
                low=100000*max(0,lo-goal,goal-hi)
                high=100000*max(abs(goal-lo),abs(goal-hi))
                legs[scope,dt,sid]=(low,high)
                demand.append((low,high))
            control=expected[scope,dt]
            check(len(demand)==int(control['legs']) and abs(fsum(z[0] for z in demand)-float(control['min_usd']))<1e-6
                  and abs(fsum(z[1] for z in demand)-float(control['loose_max']))<1e-6,'orders')
            last=current
    fees={r['d']:r for r in rows(P/'逐期卖出拆分.csv') if r['method']=='cg' and r['shift']=='1' and r['scope']=='fifth' and r['cap']=='stress'}
    months=rows(K/'逐月权益试算.csv')
    orig={r['sig'] for r in months if int(r['both_lo_rank'])<=3}
    def trial(m,b):return float(m['both_'+b])+float(m['all_trials'])
    def best(b):return {r['sig'] for r in sorted(months,key=lambda z:-trial(z,b))[:3]}
    updated=best('lo')
    check(updated==best('hi') and len(orig|updated)==4,'months')
    detail=[]
    for z in months:
        d=z['sig']
        members=list(groups[d].values())
        check(len(members)==int(z['n']),'original n')
        for r in members:
            r['picked']=r['cg']<=r['k']
            r['key_period']=d in orig|updated
            r['ref_both']=r['ref_in'] in (1,2) and r['ref_out'] in (1,2)
            w=(1./r['k'] if r['picked'] else 0.)-1./r['n']
            r['active_price_pp']=None if r['px'] is None else 100*w*r['px']
            r['active_cash_pp']=None if r['inc'] is None else 100*w*r['inc']
            for scope in ['top20','fifth']:
                for day,op,vol in [('en','a','va'),('ex','b','vb')]:
                    amount=(r[op]*r[vol]) if r[op] and r[vol] and r[op]>0 and r[vol]>0 else None
                    leg=legs.get((scope,r[day],r['sid'])) if r['cg']<=(20 if scope=='top20' else r['k']) else None
                    for idx,bound in enumerate(('min','max')):
                        r[scope+'_'+day+'_'+bound]=leg[idx] if leg else None
                        r[scope+'_'+day+'_'+bound+'_part']=leg[idx]/amount if amount and leg else None
            for scope in ['top20','fifth']:
                ratios=[r[scope+'_'+dt+'_min_part'] for dt in ('en','ex')]
                r[scope+'_peak']=max((v for v in ratios if v is not None),default=None)
                r[scope+'_unknown']=None in ratios
            detail.append(r)
        chosen=[r for r in members if r['picked']]
        check(len(chosen)==int(z['k']),'chosen')
        for tag,part in [('pick',chosen),('out',[r for r in members if not r['picked']])]:
            z[tag+'_reference']=sum(r['ref_both'] for r in part)
            z[tag+'_no_ref_pp']=fsum(r['active_price_pp'] for r in part if r['px'] is not None and not r['ref_both'])
        z['turn_max']=float(fees[d]['top_turn_hi'])
        z['turn_min']=float(fees[d]['top_turn_lo'])
        for scope,sel in [('top20',chosen[:20]),('fifth',chosen)]:
            z[scope+'_unknown']=sum(r[scope+'_unknown'] for r in sel)
            z[scope+'_one']=sum((r[scope+'_peak'] or 0)>.01 for r in sel)
            z[scope+'_ten']=sum((r[scope+'_peak'] or 0)>.1 for r in sel)
            z[scope+'_full']=sum((r[scope+'_peak'] or 0)>1 for r in sel)
        z['over10_sel_pp']=fsum(100*r['px']/r['k'] for r in chosen if r['px'] is not None and (r['fifth_peak'] or 0)>.1)
        z['over100_sel_pp']=fsum(100*r['px']/r['k'] for r in chosen if r['px'] is not None and (r['fifth_peak'] or 0)>1)
        check(abs(fsum(r['active_price_pp'] for r in members if r['px'] is not None)-float(z['price']))<1e-9,'tie')
    save(td/'逐月交易压力.csv',months)
    save(td/'四期逐股.csv',[r for r in detail if r['key_period']])
    save(td/'入选席位.csv',[r for r in detail if r['picked']])
    out=[]
    for tag,part in [('all',months),('orig3',[r for r in months if r['sig'] in orig]),('revised3',[r for r in months if r['sig'] in updated]),
                     ('rest',[r for r in months if r['sig'] not in orig]),('rest_revised',[r for r in months if r['sig'] not in updated]),
                     ('first',months[:35]),('last',months[35:])]:
        z=dict(part=tag,periods=len(part),picked=sum(int(r['k']) for r in part),fixed=20*len(part))
        for f in ('pick_reference','out_reference','top20_one','top20_ten','top20_full','top20_unknown','fifth_one','fifth_ten','fifth_full','fifth_unknown'):
            z[f]=sum(r[f] for r in part)
        for f in ('over10_sel_pp','over100_sel_pp','pick_no_ref_pp','out_no_ref_pp'):
            z[f]=fmean(r[f] for r in part)
        for b,h in [('lo','max'),('hi','min')]:
            gross=fmean(float(r['both_'+b]) for r in part)
            tr=fmean(r['turn_'+h] for r in part)
            z['base_'+b]=gross
            z['after_5bp_'+b]=gross-.05*tr
            z['other_bp_to_zero_'+b]=100*gross/tr if gross>0 else None
            z['pressure_rest_'+b]=gross-z['over10_sel_pp']
            z['trial_'+b]=fmean(trial(r,b) for r in part)
        out.append(z)
    save(td/'交易压力汇总.csv',out)
    return pins,dict(reconciled_trades=len(legs),calendar_checks=len(expected),periods=len(months),
        focus=sorted(orig|updated),positions=out[0]['picked'],other_bp='extra on selected side only, not calibrated')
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

