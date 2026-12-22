"""Bounds on two-sided weight turnover after drift, without imputing a missing return."""
import math,csv
from statistics import mean
from collections import defaultdict
from itertools import groupby
from pathlib import Path
from tempfile import TemporaryDirectory
from returns_v40 import METHODS,check,read,sha,write,now,connect,M,guard,external_output_lock
from stress_all_v40 import X,OUT as S,prepare,rows,save
CODE=Path(__file__).resolve()
OUT=X/('权重漂移与费用-'+sha(CODE)[:12])

def interval(prior,target,cap):
    # Normalized known holdings scale by (1-u) when unknowns have ending weight u.
    # Overlap increases until the missing names can occupy their whole target weight.
    # Minimum overlap is achieved by concentrating on one missing name at an endpoint.
    if not prior:return 1.,1.,0
    unknown={sid for sid,v in prior.items() if v is None}
    known={sid:v for sid,v in prior.items() if v is not None}
    mass=math.fsum(known.values())
    check(mass>0 and all(v>=0 and math.isfinite(v) for v in known.values()),'invalid wealth')
    share=1/len(target)
    common=[known[k]/mass for k in known.keys()&target]
    k=len(unknown&target)
    limit=0 if not unknown else (1. if cap is None else cap*len(unknown)/(mass+cap*len(unknown)))
    peak=min(limit,k*share)
    def overlap(u):return math.fsum(min(share,v*(1-u)) for v in common)
    best=overlap(peak)+peak
    floor=min(overlap(0),overlap(limit)+(min(share,limit) if k==len(unknown) else 0))
    low=max(0.,2*(1-best))
    high=max(0.,2*(1-floor))
    check(-1e-10<=low<=high+1e-10 and high<=2.000000001,'interval')
    return low,high,len(unknown)

def test():
    # Exhaust corners, retained and dropped unknowns, and changing target sizes.
    for target in [{'a','b'},{'a','b','c'},{'b','c'},{'b','z'},{'a','c','z','x'}]:
        for cap in (None,2):
            before={'a':.7,'b':None,'c':None,'x':1.3}
            a,b,_=interval(before,target,cap)
            for i in range(21):
                for j in range(21-i):
                    h={'a':.7,'b':i/5,'c':j/5,'x':1.3}
                    actual=sum(abs(h.get(s,0)/sum(h.values())-int(s in target)/len(target)) for s in h.keys()|target)
                    check(a-1e-10<=actual<=b+1e-10,'stress grid')
                    exact=interval(h,target,cap)
                    check(abs(actual-exact[0])<1e-10 and abs(actual-exact[1])<1e-10,'exact')
    check(interval({'a':1.,'b':1.},{'a','b'},None)==(0.,0.,0),'no trade')
    check(interval({'a':1.,'b':2.},{'c'},None)==(2.,2.,0),'full replacement')

def run(db,td):
    q=db.execute
    check(q("""with t as (select en,lag(ex) over(partition by lane order by d) last_ex from w)
      select count(*),countif(en<>last_ex) from t""").fetchall()==[(1578,0)],'discontinuous')
    prior={}
    records=[]
    before={(r['method'],r['scope'],r['d']):r for r in rows(S/'逐期压力.csv')}
    def estimate(key,curr,terminal):
        prev=prior.get(key)
        prior[key]=curr
        ans={}
        for name,cap in [('open',None),('stress',2)]:
            lo,hi,count=interval(prev,curr.keys(),cap)
            ans[name+'_lo']=lo+int(terminal)
            ans[name+'_hi']=hi+int(terminal)
        ans['unresolved']=count
        return ans
    stream=q("""select lane,d,sid,1+ret+extra gross,cm,cg,eq,up_r,down_r from src order by lane,d,sid""")
    def batches():
        while batch:=stream.fetchmany(65536):yield from batch
    for (lane,d),g in groupby(batches(),key=lambda r:r[:2]):
        group=list(g)
        n=len(group)
        universe={r[2]:r[3] for r in group}
        base=None
        for col,method in enumerate(METHODS,4):
            if group[0][col] is None:continue
            for scope,k in [('top20',20),('fifth',(n+4)//5)]:
                ref=before.pop((method,scope,str(d)))
                end=ref['seq']==ref['total']
                if base is None:base=estimate(lane,universe,end)
                chosen={r[2]:r[3] for r in group if r[col]<=k}
                check(len(chosen)==k and len(universe)==n,'denominator')
                top=estimate((method,scope),chosen,end)
                row=dict(method=method,scope=scope,d=str(d),seq=int(ref['seq']),total=int(ref['total']),
                    gross=float(ref['gross']),old_turn=float(ref['turn']),old_base=float(ref['base_turn']),
                    **{'top_'+k:v for k,v in top.items()},**{'pool_'+k:v for k,v in base.items()})
                for name in ['open','stress']:
                    row[name+'_diff_lo']=top[name+'_lo']-base[name+'_hi']
                    row[name+'_diff_hi']=top[name+'_hi']-base[name+'_lo']
                records.append(row)
    check(not before and len(records)==6452,'periods')
    save(td/'逐期权重漂移.csv',records)
    groups=defaultdict(list)
    for r in records:
        for s in ['全段','前半' if r['seq']*2<=r['total'] else '后半',r['d'][:4]]:
            groups[r['method'],r['scope'],s].append(r)
    results=[]
    for (method,scope,s),part in groups.items():
        values={k:mean(r[k] for r in part) for k in ['gross','open_diff_lo','open_diff_hi','stress_diff_lo','stress_diff_hi','old_turn','old_base']}
        entry=dict(method=method,scope=scope,segment=s,n=len(part),
              top_exact=sum(r['top_unresolved']==0 for r in part),
              pool_exact=sum(r['pool_unresolved']==0 for r in part),**values)
        for bps in [0,5,10,25,50]:
            rate=bps/10000
            entry['membership_'+str(bps)]=values['gross']-rate*(values['old_turn']-values['old_base'])
            for name in ['open','stress']:
                entry[name+'_low_'+str(bps)]=values['gross']-rate*values[name+'_diff_hi']
                entry[name+'_high_'+str(bps)]=values['gross']-rate*values[name+'_diff_lo']
        results.append(entry)
    save(td/'分段净贡献区间.csv',results)

def verify(db,td):
    # Recompute every fully covered rebalance as buys plus sells by security, independent of overlap algebra.
    db.read_csv(str(td/'逐期权重漂移.csv')).create_view('intervals')
    q=db.execute
    q("""create temp table dates0 as select lane,d,lead(d) over(partition by lane order by d) nxt from w""")
    q("""create temp table holdings as with r as (
       select lane,d,sid,method,pos,1+ret+extra gross,count(*) over(partition by method,d) n
       from src unpivot(pos for method in (cm,cg,eq,up_r,down_r))),
       cohorts as (select lane,d,sid,method,gross,'top20' as scope0 from r where pos<=20
                union all select lane,d,sid,method,gross,'fifth' from r where pos<=ceil(n/5)
                union all select lane,d,sid,lane,1+ret+extra,'pool' from src)
       select method,scope0,d,nxt,sid,1./count(*) over win as wanted,gross/sum(gross) over win as ending_weight,
          count(*) over win=count(gross) over win as available
       from cohorts join dates0 using(lane,d)
       window win as (partition by method,scope0,d)""")
    q("""create temp table direct as with p0 as (
        select method,scope0,nxt as d,sid,ending_weight from holdings where available and nxt is not null),
       complete as (select distinct method,scope0,d from p0),
       n0 as (select method,scope0,d,sid,wanted from holdings semi join complete using(method,scope0,d))
       select method,scope0,d,sum(abs(coalesce(wanted,0)-coalesce(ending_weight,0))) gross
        from p0 full join n0 using(method,scope0,d,sid) group by 1,2,3""")
    for label,join in [('top','a.method=b.method and a.scope=b.scope0'),
                 ('pool',"""b.scope0='pool' and b.method=if(a.method in ('cm','cg','eq'),'long','short')""")]:
        check(q(f"""select count(*),countif((a.seq>1 and a.{label}_unresolved=0)<>(b.gross is not null)
             or (a.{label}_unresolved=0 and
             (abs(a.{label}_open_lo-(if(a.seq=1,1,b.gross)+if(a.seq=a.total,1,0)))>1e-9
             or abs(a.{label}_open_hi-a.{label}_open_lo)>1e-9))
             or a.{label}_stress_lo<a.{label}_open_lo-1e-9 or a.{label}_stress_hi>a.{label}_open_hi+1e-9)
            from intervals a left join direct b on a.d=b.d and {join}""").fetchall()==[(6452,0)],label+' independent')
    previous={(r['method'],r['scope'],r['segment']):r for r in rows(S/'分段压力.csv')}
    for x in rows(td/'分段净贡献区间.csv'):
        ref=previous.pop((x['method'],x['scope'],x['segment']))
        for b in ['25','50']:
            check(abs(float(x['membership_'+b])-float(ref['net'+b]))<1e-10,'membership reconciliation')
    check(not previous,'all groups')

if __name__=='__main__':
    guard(OUT,8<<30)
    test()
    with external_output_lock(M/'V4.0.lock'),connect() as db:
        pins=prepare(db)
        p=S/'复验.json'
        check(sha(p)=='b5a6f63cca05022b6da04ed48abffbcbc36620ba517c507a13e55010bf2f4b93'
           and all(sha(S/k)==h for k,h in read(p)['files'].items()),'prior')
        pins[str(p)]=sha(p)
        if not OUT.exists():
            with TemporaryDirectory(dir=X) as work:
                td=Path(work)
                run(db,td)
                verify(db,td)
                (td/CODE.name).write_bytes(CODE.read_bytes())
                write(td/'复验.json',dict(at=now(),pins=pins,formal=False,grade='C',
                  note='仅约束换手费用，不约束未知收益。按可计价格和分红估算漂移。未计项为非负未知，open 不限上界，stress 假设未知头寸期末总价值最多为其期初总价值的两倍。两侧分别取界。费率乘双边交易额。首尾全额计费。',
                  files={p.name:sha(p) for p in td.iterdir()}))
                guard(OUT)
                td.rename(OUT)
        doc=read(OUT/'复验.json')
        check(doc['pins']==pins and all(sha(OUT/k)==h for k,h in doc['files'].items()),'readback')
        print(OUT,sha(OUT/'复验.json'))
        for r in rows(OUT/'分段净贡献区间.csv'):
            if r['segment']=='全段':
                print(r['method'],r['scope'],r['top_exact'],r['pool_exact'],*[round(float(r[k])*100,4)
                   for k in ['stress_low_25','stress_high_25','stress_low_50','stress_high_50','open_low_50','open_high_50']])

