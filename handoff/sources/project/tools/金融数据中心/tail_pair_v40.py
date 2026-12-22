"""Attribute opening-price tails on the common schedule without changing any portfolio."""
from pathlib import Path
from tempfile import TemporaryDirectory
from statistics import fmean
from collections import defaultdict
from returns_v40 import M,guard,check,external_output_lock,connect,read,write,now,sha
from fee_match_v40 import OUT as FEE,X,Y,P,rows,save
CODE=Path(__file__).resolve()
OUT=X/('五榜大涨依赖-'+sha(CODE)[:12])
NOTE='同窗配对，价格涨跌至少50%单列；保留现金项、原权重与全部费用。缺失不定价。其余贡献不代表删股交易。'
def run(db,td):
    pins={}
    for folder,h,n in [(FEE,'bd919be267dd9b274533db5ce8f6714d139421810fdc641e7227e0afb8845419','同窗费用复算.csv'),
        (P,'b788a3dce9f09087e52c37294d3b88b12907363fa430c044e74c582f22edb63b','逐期卖出拆分.csv'),
        (Y,'825b3fdb27ff71bb15ec3ce0d64e7d463c46cf775eb45600f1b47818be31e784','一日延迟逐股.parquet')]:
        meta=folder/'复验.json'
        check(sha(meta)==h and not read(meta)['formal'] and sha(folder/n)==read(meta)['files'][n],n)
        pins[str(meta)]=h
        pins[str(folder/n)]=sha(folder/n)
    q=db.execute
    db.read_parquet(str(Y/'一日延迟逐股.parquet')).create_view('panel')
    check(q('select count(*),max(end2) from panel').fetchone()[0]==2490063,'source')
    check(not q("""select 1 from panel where end2 is not null group by lane,d having count(distinct sid)<>min(scored_n)
      or count(*)<>max(scored_n) or max(end2)>date '2020-12-31' or min(en)<=d or min(start2)<=d""").fetchall(),'clock')
    q("""create temp view signals as with main as (
        select d,sid,ticker,scored_n n,ret,extra,new_price,new_extra,cm,cg,eq,up_r,down_r
        from panel where end2 is not null)
      select *,if(scope='top20',20,(n+4)//5) k,pos<=k pick,if(pick,1./k,0.)-1./n wt
      from main unpivot(pos for method in (cm,cg,eq,up_r,down_r))
      cross join (values ('top20'),('fifth')) t(scope)""")
    q("""copy (select * from signals where abs(ret)>=.5 or abs(new_price)>=.5
        order by method,scope,d,sid) to ? (format parquet)""",[str(td/'极端价格逐股.parquet')])
    reference={(r['method'],r['scope'],r['shift'],r['d']):float(r['gross_pp']) for r in rows(P/'逐期卖出拆分.csv')
                if r['cap']=='stress' and int(r['seq'])<=1507}
    groups=defaultdict(list)
    periods=[]
    for shift,px,cash,other in [('0','ret','extra','new_price'),('1','new_price','new_extra','ret')]:
        cur=q(f"""with a as (select *,{px} price,{cash} payment,{other} alt from signals)
        select method,scope,d,min(k) target,countif(pick) chosen,count(*) total,min(n) expected,fsum(wt) balance,
          countif(price is null) missing,countif(pick and price is null) missing_pick,
          countif(price>=.5) jumps,countif(price>=.5 and pick) jump_picks,
          countif(price>=.5 and pick and alt>=.5) also_jumped,countif(price>=.5 and pick and alt is null) unmatched,
          countif(price<=-.5 and pick) crash_picks,
          100*fsum(if(price>=.5 and pick,price/k,0)) jump_top,
          100*fsum(if(price>=.5,price/n,0)) jump_pool,
          100*fsum(if(price>=.5,wt*price,0)) jump,
          100*fsum(if(price<=-.5,wt*price,0)) crash,
          100*fsum(if(abs(price)<.5,wt*price,0)) other_px,
          100*fsum(wt*payment) cash,
          100*fsum(wt*price) price_pp
          from a group by method,scope,d order by method,scope,d""")
        names=[v[0] for v in cur.description]
        for tup in cur.fetchall():
            z=dict(zip(names,tup),shift=shift)
            m,s,d=tup[:3]
            gross=reference[m,s,shift,str(d)]
            check(z['target']==z['chosen'] and z['total']==z['expected'] and abs(z['balance'])<1e-9,'denominator')
            check(abs(z['jump_top']-z['jump_pool']-z['jump'])<1e-9 and abs(gross-z['price_pp']-z['cash'])<1e-9
               and abs(z['price_pp']-z['other_px']-z['jump']-z['crash'])<1e-9,(m,s,d,gross,z))
            z['gross']=gross
            groups[m,s,shift].append(z)
            periods.append(z)
    check(len(periods)==len(reference)==12896,'periods')
    save(td/'逐期涨跌贡献.csv',periods)
    out=[]
    for r in rows(FEE/'同窗费用复算.csv'):
        a=groups[r['method'],r['scope'],r['shift']]
        n=len(a)
        b={'all':a,'first':a[:n//2],'last':a[n//2:]}[r['segment']]
        check(len(b)==int(r['periods']) and abs(fmean(z['gross'] for z in b)-float(r['known_pp']))<1e-9,'fee tie')
        for k in ('chosen','missing_pick','jumps','jump_picks','also_jumped','unmatched','crash_picks'):
            r[k]=sum(z[k] for z in b)
        for k in ('jump_top','jump_pool','jump','crash','other_px','cash'):
            r[k]=fmean(z[k] for z in b)
        for leg in ['lo','hi']:
            for fee in ('other25','doubled'):
                full=float(r[f'{fee}_pp_{leg}'])
                r[f'{fee}_rest_{leg}']=full-r['jump']
                r[f'{fee}_middle_{leg}']=full-r['jump']-r['crash']
        out.append(r)
    check(len(out)==240,'fee rows')
    save(td/'涨跌与费用.csv',out)
    return pins,dict(periods=len(periods),scenarios=len(out),months=70,days=1507)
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

