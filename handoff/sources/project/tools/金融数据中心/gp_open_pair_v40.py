"""Second open-to-open price calculation. Do not impute missing prices or refresh the list."""

from pathlib import Path
from tempfile import TemporaryDirectory
from math import fsum,isfinite
from statistics import fmean
from collections import defaultdict,Counter
from kibot_reference import BRANCH,inventory,LEDGER
from returns_v40 import M,guard,check,external_output_lock,connect,read,write,now,sha
from gp_months_v40 import X,Y,bind,rows,save
from gp_seat_checks_v40 import OUT as A
from gp_key_rights_v40 import OUT as K
CODE=Path(__file__).resolve()
OUT=X/('长线异源逐股复算-'+sha(CODE)[:12])
NOTE='Kibot split 同码同日原件对照，不能证明历史身份。保留冻结权重，仅核价格贡献差。来源混合只作敏感度，不用于修正或独立验收。'
def run(db,td):
    pins={}
    bind(pins,A,'61bf98ebc5e0204139231e0ca67322433de2057609245ede1bd8228258ba4cad','入选席位.csv','交易压力汇总.csv')
    bind(pins,K,'f177b0f2346a77a262e35bb4d906fd8588c0b3dd39891b6d0148be461d1321f0','逐月权益试算.csv')
    bind(pins,Y,'825b3fdb27ff71bb15ec3ce0d64e7d463c46cf775eb45600f1b47818be31e784','一日延迟逐股.parquet')
    reg=inventory()['split']
    pins[str(LEDGER)]=sha(LEDGER)
    db.read_parquet(str(Y/'一日延迟逐股.parquet')).create_view('y')
    cur=db.execute("""select d,sid,ticker,start2,end2,scored_n,cg,cm,eq,a,b,new_price,new_extra from y
        where lane='long' order by ticker,d""")
    work=cur.fetchall()
    wanted=defaultdict(set)
    for d,sid,s,en,ex,*_ in work:
        check(2015<=d.year and d<en<ex and ex.year<=2020,'segment')
        wanted[s].update((en,ex))
    check(len(work)==27698 and len(wanted)==823,'universe')
    found={}
    for s,dates in wanted.items():
        if s not in reg:continue
        p=BRANCH/'raw/kibot/split'/(s+'.csv')
        check(p.resolve().is_relative_to(M.parents[1].resolve()),p)
        h=sha(p)
        check(h==reg[s]['sha256'] and p.stat().st_size==reg[s]['bytes'],s)
        pins[str(p.resolve())]=h
        need={d.strftime('%m/%d/%Y').encode():d for d in dates}
        with p.open('rb') as f:
            for i,line in enumerate(f,1):
                token=line.partition(b',')[0]
                if token not in need:continue
                dt=need[token]
                _,op,hi,lo,cl,vol=line.split(b',')
                a,b,c,e,v=map(float,(op,hi,lo,cl,vol))
                check((s,dt) not in found,'duplicate')
                found[s,dt]=(a,v,i,all(map(isfinite,(a,b,c,e,v))) and 0<c<=a<=b and v>0)
    details=[]
    by=defaultdict(list)
    for d,sid,s,en,ex,n,cg,cm,eq,a,b,r,inc in work:
        left=found.get((s,en))
        right=found.get((s,ex))
        px=None
        if r is None:state='PRIMARY_PENDING'
        elif s not in reg:state='NO_SYMBOL'
        elif not left or not right:state='NO_DATE'
        elif not (left[3] and right[3]):state='BAR_OR_VOLUME'
        else:
            px=right[0]/left[0]-1
            err=max(abs(a/left[0]-1),abs(b/right[0]-1))
            state='MATCH' if err<1e-10 else 'WITHIN_1PCT' if err<=.01 else 'LEVEL_ALERT'
        z=dict(d=str(d),sid=sid,ticker=s,en=en,ex=ex,n=n,k=(n+4)//5,cg=cg,cm=cm,eq=eq,a=a,b=b,price=r,
               extra=inc,first=left[0] if left else None,last=right[0] if right else None,first_line=left[2] if left else None,
               last_line=right[2] if right else None,state=state,other=px,change=px-r if px is not None else None)
        details.append(z)
        by[str(d)].append(z)
    save(td/'逐股开盘复算.csv',details)
    prior=rows(K/'逐月权益试算.csv')
    orig={r['sig'] for r in prior if int(r['both_lo_rank'])<=3}
    revised={r['sig'] for r in sorted(prior,key=lambda r:-float(r['both_lo'])-float(r['all_trials']))[:3]}
    history={r['sig']:r for r in prior}
    periods=[]
    summary=[]
    for method in ['cm','cg','eq']:
        for scope in ['top20','fifth']:
            entries=[]
            for sig,items in sorted(by.items()):
                k=20 if scope=='top20' else items[0]['k']
                n=len(items)
                check(n==int(history[sig]['n']) and sum(j[method]<=k for j in items)==k,'original size')
                z=dict(method=method,scope=scope,d=sig,n=n,k=k,base_lo=None,base_hi=None,prior_trial_lo=None,prior_trial_hi=None)
                wt=lambda j:100*((1/k if j[method]<=k else 0)-1/n)
                z['price_pp']=fsum(wt(r)*r['price'] for r in items if r['price'] is not None)
                z['delta_pp']=fsum(wt(r)*r['change'] for r in items if r['change'] is not None)
                z['level_delta_pp']=fsum(wt(r)*r['change'] for r in items if r['state']=='LEVEL_ALERT')
                for name,a in [('picked',[r for r in items if r[method]<=k]),('pool',items)]:
                    den=len(a)
                    z[name+'_common']=sum(r['other'] is not None for r in a)
                    z[name+'_alert']=sum(r['state']=='LEVEL_ALERT' for r in a)
                    z[name+'_known']=sum(r['price'] is not None for r in a)
                    z[name+'_delta']=100*fsum(r['change'] for r in a if r['other'] is not None)/den
                check(abs(z['delta_pp']-z['picked_delta']+z['pool_delta'])<1e-10,'active')
                if method=='cg' and scope=='fifth':
                    m=history[sig]
                    check(abs(z['price_pp']-float(m['price']))<1e-9,'prior price')
                    for b in ('lo','hi'):
                        z['base_'+b]=float(m['both_'+b])
                        z['prior_trial_'+b]=z['base_'+b]+float(m['all_trials'])
                entries.append(z)
            periods.extend(entries)
            for label,part in [('all',entries),('first',entries[:35]),('last',entries[35:]),
                      ('orig3',[z for z in entries if z['d'] in orig]),('rest',[z for z in entries if z['d'] not in orig]),
                      ('new_rest',[z for z in entries if z['d'] not in revised])]:
                s=dict(method=method,scope=scope,segment=label,months=len(part))
                for key in ('k','n','picked_known','picked_common','picked_alert','pool_known','pool_common','pool_alert'):
                    s[key]=sum(z[key] for z in part)
                for key in ('price_pp','delta_pp','level_delta_pp','picked_delta','pool_delta'):
                    s[key]=fmean(z[key] for z in part)
                if method=='cg' and scope=='fifth':
                    for b in ('lo','hi'):
                        for start in ('base','prior_trial'):
                            key=start+'_'+b
                            s[key]=fmean(z[key] for z in part)
                            s['paired_adjustment_'+key]=s[key]+s['delta_pp']
                            s['small_diff_only_'+key]=s[key]+s['delta_pp']-s['level_delta_pp']
                else:
                    for b in ('lo','hi'):
                        for start in ('base','prior_trial'):
                            key=start+'_'+b
                            for p in ('','paired_adjustment_','small_diff_only_'):s[p+key]=None
                summary.append(s)
    check(len(periods)==420 and len(summary)==36,'methods')
    save(td/'逐期异源影响.csv',periods)
    save(td/'长线对照汇总.csv',summary)
    counts=Counter(r['state'] for r in details)
    # Count once per security and scheduled rebalance, including shared boundary trades.
    risk={}
    for r in rows(A/'入选席位.csv'):
        for when in ['en','ex']:
            field='fifth_'+when+'_min_part'
            if r[field] and float(r[field])>1:
                key=(r[when],r['sid'])
                v=r[field]
                if key in risk:check(abs(risk[key]['ratio']-float(v))<1e-9,'consecutive')
                else:risk[key]=dict(dt=key[0],sid=key[1],ticker=r['ticker'],ratio=float(v),min_usd=r['fifth_'+when+'_min'])
    save(td/'超全日量去重.csv',sorted(risk.values(),key=lambda z:(z['dt'],z['sid'])))
    return pins,dict(records=len(details),counts=dict(counts),pairs=len(found),over_day=len(risk),affected_ids=len(set(k[1] for k in risk)))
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

