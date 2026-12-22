"""Joint dividend, membership cost and missing-weight stress. No trades or changes to frozen lists."""
import csv,math
from collections import defaultdict
from itertools import groupby
from pathlib import Path
from statistics import mean
from tempfile import TemporaryDirectory
from returns_v40 import M, METHODS, guard, check, connect, sha, read, write, now, external_output_lock
from event_legs_v40 import load, DEST as E
from breadth_v40 import X, rows, DEST as B
from compare_breadth_v40 import DEST as C
from pressure_v40 import DEST as P
from cash_path_v40 import DEST as D

CODE=Path(__file__).resolve()
OUT=X/('分红换手与缺口-'+sha(CODE)[:12])
def prepare(db):
    pins=load(db)
    for folder,h in [(E,'62708c2e3de3db7d2a77da623fd8fbc4cdde8b965b0ac7e209d68a7da6c5f75b'),
      (B,'0cc5e79fbd8f3899fd8f1e59b45d5a7d9de1da72707d64b1f9d4c2f39cde9a21'),
      (C,'d83aaa9dbd39b390bc5293579233684b86c9650df6f78cc763d51615468193c0'),
      (P,'54c9e0b44df4bc92a56cdffd6a070f5275dc83dcd03ae906a5c2c57543c3b7a7'),
      (D,'0d56771f36dc61e08a720e6f579b16cf9e5ebbe7a7666a0b8f328435da96dada')]:
        p=folder/('核对.json' if folder==D else '复验.json')
        check(sha(p)==h and all(sha(folder/k)==v for k,v in read(p)['files'].items()),p)
        pins[str(p)]=h
    db.read_csv(str(D/'分红贡献.csv')).create_view('divs')
    db.read_csv(str(E/'行业代码复核.csv')).create_view('sic')
    q=db.execute
    q("""create temp table src as select f.lane,f.d,f.sid,f.cm,f.cg,f.eq,f.up_r,f.down_r,
          coalesce(p.price_r,s.recode_r) ret, case when p.div_due then c.cash_increment else 0 end extra,
          p.div_due,c.sid is not null as linked
       from pool f join panel p using(lane,d,sid,ticker,en,ex)
       left join sic s using(lane,d,sid,ticker) left join divs c using(lane,d,sid,ticker)""")
    check(q("""select count(*),count(distinct(lane,d,sid)),countif(div_due<>linked),
            countif(ret is null and extra<>0),countif(extra is null)
          from src""").fetchall()==[(2490063,2490063,0,0,109)],'cash keys')
    return pins

def series(db,td):
    schedule={(r['method'],r['d']):r for r in rows(P/'逐期名单换手.csv')}
    prev={}
    output=[]
    def turnover(key,ids,seq,n):
        old=prev.get(key,set())
        check(bool(old)==(seq>1),'start')
        prev[key]=ids
        return (1 if not old else 2*(1-len(ids&old)/max(len(ids),len(old))))+(seq==n)
    def calc(g):
        lane,d=g[0][:2]
        ordered=range(3,6) if lane=='long' else range(6,8)
        methods=list(METHODS)
        pool={r[2] for r in g}
        n=len(pool)
        check(len(g)==n,'unique')
        def measure(items):
            # Unknown amounts remain missing and enter a separate exposure total.
            return (math.fsum(r[8] for r in items if r[8] is not None)/len(items),
               math.fsum(r[9] for r in items if r[9] is not None)/len(items),
               sum(r[8] is None for r in items),sum(r[8] is not None and r[9] is None for r in items))
        price,cash,miss,div=measure(g)
        base_turn=None
        for col in ordered:
            method=methods[col-3]
            ref=schedule.pop((method,str(d)))
            seq,total=int(ref['seq']),int(ref['periods_n'])
            if base_turn is None:base_turn=turnover(lane,pool,seq,total)
            check(abs(base_turn-float(ref['benchmark_gross']))<1e-11,'base turnover')
            for label,k in [('top20',20),('fifth',(n+4)//5)]:
                part=[r for r in g if r[col]<=k]
                check(len(part)==k and k<n,'seats')
                turn=turnover((method,label),{r[2] for r in part},seq,total)
                if label=='top20':check(abs(turn-float(ref['membership_gross']))<1e-11,'seat turnover')
                a,b,m,v=measure(part)
                # Offset the overlapping benchmark holdings before stressing the residuals.
                exposure=m*(1/k-1/n)+(miss-m)/n
                div_exp=v*(1/k-1/n)+(div-v)/n
                gross=(a-price)+(b-cash)
                output.append(dict(method=method,d=str(d),scope=label,seq=seq,total=total,n=n,k=k,
                   miss_pool=miss,miss_top=m,unknown_div_pool=div,unknown_div_top=v,
                   price_diff=a-price,cash_diff=b-cash,gross=gross,turn=turn,base_turn=base_turn,
                   net25=gross-.0025*(turn-base_turn),net50=gross-.005*(turn-base_turn),
                   free_base25=gross-.0025*turn,free_base50=gross-.005*turn,
                   exposure=exposure,div_exp=div_exp))
    stream=db.execute('select * from src order by lane,d,sid')
    def batches():
        while data:=stream.fetchmany(32768):yield from data
    for _,g in groupby(batches(),key=lambda r:r[:2]):calc(list(g))
    check(not schedule and len(output)==6452,'all windows')
    save(td/'逐期压力.csv',output)
    groups=defaultdict(list)
    for r in output:
        for segment in ('全段','前半' if 2*r['seq']<=r['total'] else '后半',r['d'][:4]):
            groups[r['method'],r['scope'],segment].append(r)
    summary=[]
    for (method,scope,segment),rr in groups.items():
        x={key:mean(a[key] for a in rr) for key in ['price_diff','cash_diff','gross','turn','base_turn','net25',
                'net50','free_base25','free_base50','exposure','div_exp']}
        # Scenarios, not statistical bounds. Exposures are positive sums of absolute signed weights.
        for shock in [.1,.5,1]:
            x['price_stress_'+str(int(shock*100))]=x['net25']-shock*x['exposure']
        x['break_even_missing']=x['net25']/x['exposure'] if x['exposure'] and x['net25']>0 else None
        summary.append(dict(method=method,scope=scope,segment=segment,periods=len(rr),**x))
    save(td/'分段压力.csv',summary)
    return summary

def save(path,records):
    with path.open('w',newline='') as f:
        w=csv.DictWriter(f,list(records[0]))
        w.writeheader()
        w.writerows(records)

def audit(db,td):
    db.read_csv(str(td/'逐期压力.csv')).create_view('report')
    db.read_csv(str(B/'逐期五组.csv')).create_view('bands')
    db.read_csv(str(D/'逐期分红.csv')).create_view('flows')
    db.read_csv(str(E/'逐期核对.csv')).create_view('legs')
    q=db.execute
    # SQL cohort overlap and account weights calculated independently from the ordered sets.
    q("""create temp table tall as
      with all_ranks as (select d,method,sid,pos,ret,extra,count(*) over(partition by method,d) n0
          from src unpivot(pos for method in (cm,cg,eq,up_r,down_r)))
      select d,method,sid,pos,ret,extra,n0,ceil(n0/5)::int lim from all_ranks""")
    q("""create temp table agg as with memberships as (
         select t.d,t.method,t.sid,r.scope,t.n0,r.seq,r.total,t.ret,t.extra,
             if(r.scope='fifth',t.lim,20) target_n,if(t.pos<=target_n,1./target_n,0.) w
         from tall t join report r using(method,d)),
       targets as (select *,w-1./n0 diff,
          lag(seq) over win as prior,lag(w) over win as oldw
          from memberships window win as (partition by method,scope,sid order by d))
       select d,method,scope,count(*) n0,countif(w>0) k0,sum(ret*diff) p0,sum(extra*diff) c0,
          sum(if(ret is null,abs(diff),0.)) x0,sum(if(ret is not null and extra is null,abs(diff),0.)) y0,
          max(if(seq=1,1.,2.)+if(seq=total,1.,0.))-2*sum(if(prior=seq-1,least(oldw,w),0.)) turnover
       from targets group by 1,2,3""")
    check(q("""select count(*),countif(n0<>n or k0<>k or p0 is null or c0 is null or abs(turn-turnover)>1e-10
      or abs(price_diff-p0)>1e-10 or abs(cash_diff-c0)>1e-10 or abs(x0-exposure)>1e-10 or abs(y0-div_exp)>1e-10
      or abs(net25-(p0+c0-.0025*turnover+.0025*base_turn))>1e-10
      or abs(net50-(p0+c0-.005*turnover+.005*base_turn))>1e-10)
      from report join agg using(method,d,scope)""").fetchall()==[(6452,0)],'independent weight audit')
    check(q("""select count(*),countif(abs(r.price_diff-g.contribution_diff-g.sic_delta)>1e-11 or
         abs(r.cash_diff-f.selected_cash+f.base_cash)>1e-11) from report r join flows f using(method,d)
         join legs g using(method,d) where scope='top20'""").fetchall()==[(3226,0)],'top20')
    check(q("""with groups0 as (select d,method, max(contribution) filter(where bucket=1)-
         sum(contribution*expected)/sum(expected) expected from bands group by d,method)
         select count(*),countif(abs(expected-price_diff)>1e-11) from groups0 join report using(method,d)
         where scope='fifth'""").fetchall()==[(3226,0)],'fifth')
    check(len(rows(td/'分段压力.csv'))==90,'segments')

if __name__=='__main__':
    guard(OUT,6<<30)
    with external_output_lock(M/'V4.0.lock'),connect() as db:
        pins=prepare(db)
        if not OUT.exists():
            with TemporaryDirectory(dir=X) as t:
                td=Path(t)
                series(db,td)
                audit(db,td)
                (td/CODE.name).write_bytes(CODE.read_bytes())
                write(td/'复验.json',dict(at=now(),pins=pins,formal=False,grade='C',periods=6452,
                 note='各组等权原分母。现金除息再投情景。费用按名单变更买卖金额估算，首尾计费，未计漂移和冲击。缺价压力仅对未覆盖价格施加不利变化，不含未核权益。前五分之一仅事后探索。',
                 files={p.name:sha(p) for p in td.iterdir()}))
                guard(OUT)
                td.rename(OUT)
        doc=read(OUT/'复验.json')
        check(doc['pins']==pins and all(sha(OUT/f)==v for f,v in doc['files'].items()),'readback')
        print(OUT,sha(OUT/'复验.json'))
        for r in rows(OUT/'分段压力.csv'):
            if r['segment']=='全段':print(r['method'],r['scope'],*[round(100*float(r[k]),4)
               for k in ['price_diff','cash_diff','net25','net50','exposure','price_stress_10']])

