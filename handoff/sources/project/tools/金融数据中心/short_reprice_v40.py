"""Recalculate price-only substitutions, turnover after drift and cost impact. No changes to official inputs."""
from pathlib import Path
from tempfile import TemporaryDirectory
from itertools import groupby
from statistics import fmean
from collections import defaultdict
from math import fsum
from returns_v40 import M,guard,check,external_output_lock,connect,read,write,now,sha
from gp_months_v40 import X,P,bind,save,rows
from short_pair_v40 import OUT as S
from fee_match_v40 import OUT as FEE
from drift_v40 import interval
CODE=Path(__file__).resolve()
OUT=X/('短线开盘与费用重算-'+sha(CODE)[:12])
NOTE='只替换双源匹配的价格贡献，其余原样，现金增量不重估。逐日重算漂移与换手。不估填缺价，二倍仅约束未核市值对费用的影响。'
def run(db,td):
    pins={}
    bind(pins,S,'7bc4ef4855a4b5f3d89b8aef06c017c6059506349e24662c92a273abfb891a18','短线同码两端.parquet')
    bind(pins,FEE,'bd919be267dd9b274533db5ce8f6714d139421810fdc641e7227e0afb8845419','同窗费用复算.csv')
    bind(pins,P,'b788a3dce9f09087e52c37294d3b88b12907363fa430c044e74c582f22edb63b','逐期卖出拆分.csv')
    pins[str(CODE.with_name('drift_v40.py'))]=sha(CODE.with_name('drift_v40.py'))
    ref={(r['method'],r['scope'],int(r['shift']),r['d']):r for r in rows(P/'逐期卖出拆分.csv')
        if r['method'] in ('up_r','down_r') and r['cap']=='stress' and int(r['seq'])<=1507}
    db.read_parquet(str(S/'短线同码两端.parquet')).create_view('z')
    cur=db.execute("""select t,d,sid,n,up_r,down_r,r,cash,delta,1+r+cash,1+r+cash+coalesce(delta,0)
                        from z order by t,d,sid""")
    def stream():
        while batch:=cur.fetchmany(32768):yield from batch
    def portions(g):
        n=len(g)
        return [fsum(x[i] for x in g if x[i] is not None)*100/n for i in (6,7,8)]+[fsum(x[6] for x in g if x[8] is not None)*100/n]
    prev={}
    def recalc(key,g):
        curr={x[2]:x[10] for x in g}
        old=prev.get(key)
        prev[key]=curr
        return interval(old,curr.keys(),2)[:2]
    out=[]
    for (t,d),it in groupby(stream(),lambda v:v[:2]):
        allrows=list(it)
        n=allrows[0][3]
        check(n==len(allrows),'n')
        bp=portions(allrows)
        base=recalc(('pool',t),allrows)
        for m,i in [('up_r',4),('down_r',5)]:
            for scope,k in [('top20',20),('fifth',(n+4)//5)]:
                pick=[x for x in allrows if x[i]<=k]
                check(len(pick)==k,'k')
                a,b,dp,mp=[x-y for x,y in zip(portions(pick),bp)]
                v=ref.pop((m,scope,t,str(d)))
                check(abs(a+b-float(v['gross_pp']))<1e-9,'price/cash '+str((d,m,t,a,b,v['gross_pp'])))
                top=recalc((m,scope,t),pick)
                j=int(v['seq'])
                r=dict(method=m,scope=scope,shift=t,d=str(d),en=v['en'],ex=v['ex'],seq=j,n=n,k=k,
                    compare=sum(x[8] is not None for x in pick),price_known=sum(x[6] is not None for x in pick),
                    px=a,cash=b,matched_px=mp,change=dp,known_pp=a+b,scenario_pp=a+b+dp)
                for p,side in [('top',top),('pool',base)]:
                    for ii,tag in enumerate(['lo','hi']):
                        r[p+'_'+tag]=side[ii]+int(j==1507)
                        r[p+'_orig_'+tag]=float(v[p+'_turn_'+tag])-int(v['seq']==v['total'])+int(j==1507)
                r.update(ppm_lo=float(v['ppm_lo']),ppm_hi=float(v['ppm_hi']),ppm_exit=float(v['ppm_exit']))
                out.append(r)
    check(len(out)==12056 and not ref,'completeness')
    save(td/'重算逐日.csv',out)
    grp=defaultdict(list)
    for r in out:grp[r['method'],r['scope'],r['shift']].append(r)
    result=[]
    for v in rows(FEE/'同窗费用复算.csv'):
        if v['method'] not in ('up_r','down_r') or v['cap']!='stress':continue
        g=grp[v['method'],v['scope'],int(v['shift'])]
        a={'all':g,'first':g[:753],'last':g[753:]}[v['segment']]
        check(len(a)==int(v['periods']) and abs(fmean(p['known_pp'] for p in a)-float(v['known_pp']))<1e-9,'matched')
        r={k:v[k] for k in ('method','scope','shift','baseline','segment','periods')}
        r.update({k:sum(p[k] for p in a) for k in ('k','compare','price_known')})
        r.update({k:fmean(p[k] for p in a) for k in ('known_pp','matched_px','change','scenario_pp')})
        for b,rev in [('lo','hi'),('hi','lo')]:
            for version in ['orig_','']:
                def expense(p,side,tag):
                    turnover=p[side+'_'+version+tag]
                    final=int(p['seq']==1507)
                    sell=(turnover-final-int(p['seq']==1))*.5
                    return .25*turnover+(sell*p['ppm_'+tag]+final*p['ppm_exit'])/10000
                cost=fmean(expense(p,'top',rev)-(expense(p,'pool',b) if v['baseline']=='both' else 0) for p in a)
                r[version+'fee_'+b]=cost
                for mult,f in [(1,'other25_pp_'),(2,'doubled_pp_')]:
                    r[version+f+b]=r['known_pp' if version else 'scenario_pp']-mult*cost
                    if version:check(abs(r[version+f+b]-float(v[f+b]))<1e-9,'recreate')
        result.append(r)
    check(len(result)==48,'slices')
    save(td/'短线费用情景.csv',result)
    return pins,dict(daily=len(out),summaries=len(result),compare=sum(r['compare'] for r in out if r['scope']=='top20'))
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

