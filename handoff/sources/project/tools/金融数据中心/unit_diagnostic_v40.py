"""Isolate class exposure on both sides of frozen comparisons, without excluding or replacing slots."""
from pathlib import Path
from tempfile import TemporaryDirectory
from math import fsum
from returns_v40 import M,F,guard,check,external_output_lock,connect,read,write,now,sha,inputs
from gp_months_v40 import X,bind,save,rows
from jump_class_v40 import OUT as I
from short_pair_v40 import OUT as S
from short_reprice_v40 import OUT as N
CODE=Path(__file__).resolve()
OUT=X/('短线合伙份额敏感性-'+sha(CODE)[:12])
NOTE='名称仅定位。整组、逐只及两个高频代码按原权重贡献拆分，不改规则和原名单，不模拟剔除、补位或重新估费。'
def run(db,td):
    pins=inputs(db)
    db.fetchall()
    bind(pins,S,'7bc4ef4855a4b5f3d89b8aef06c017c6059506349e24662c92a273abfb891a18','短线同码两端.parquet')
    bind(pins,N,'4b3ed97984e9a4c03919463fc62d8eda893cf91a1e5523e816368f95b5a78d9f','短线费用情景.csv')
    bind(pins,I,'bd094749433546138a05b8cf817c510fee5d54aeba1f495094b2336bea020dcf','合伙份额贡献.csv','普通股资格冲突逐日.csv')
    db.read_parquet(str(S/'短线同码两端.parquet')).create_view('s')
    q=db.execute
    q("""create temp table candidates as select t.ticker,t.name,t.category,right(t.secfilings,10) cik,
        p.sid,p.lane,p.d,w.cutoff,p.up_r,p.down_r,w.scored_n
        from tickers t join pool p on t.ticker=p.ticker and 'SHARADAR:'||t.permaticker=p.sid
        join w using(lane,d,en,ex)
        where t."table"='stocks' and regexp_matches(upper(t.name),' L[.]?P[.]?$')""")
    check(q("""select count(*),count(distinct ticker),count(distinct sid),count(distinct (sid,d)),
       countif(lane='long'),countif(up_r<=20),countif(down_r<=20),count(distinct d) from candidates""").fetchone()
       ==(12779,15,15,12779,0,157,206,1508),'scope')
    q("""copy (select * from candidates order by d,sid) to ? (format csv,header)""",[str(td/'逐日待查候选.csv')])
    q("""copy (select ticker,sid,cik,name,category,min(d) first_day,max(d) last_day,count(*) as total_days,
       countif(up_r<=20) trend,countif(down_r<=20) reversal from candidates group by all order by ticker)
       to ? (format csv,header)""",[str(td/'名称线索.csv')])
    q("""create temp table j as select p.* from s p join candidates c using(d,ticker,sid,up_r,down_r) where c.scored_n=p.n""")
    check(q('select count(*),countif((up_r<=20 or down_r<=20) and (r is null or cash is null)) from j').fetchone()==(25544,0),'matched')
    q("""copy (select * from j order by t,d,ticker) to ? (format parquet,compression zstd)""",[str(td/'同窗原权重明细.parquet')])
    stats=rows(td/'名称线索.csv')
    focus=[v['ticker'] for v in sorted(stats,key=lambda z:int(z['trend'])+int(z['reversal']),reverse=True)[:2]]
    check(focus==['MCEP','CCLP'],'priority')
    fees=rows(N/'短线费用情景.csv')
    cells=[]
    for m in ['up_r','down_r']:
        # Match the original price and cash columns independently. No forecast for an unknown seat.
        data=q(f"""select t,ticker,count(*),countif({m}<=20),countif(r is null),countif(cash is null),
          fsum(r) filter({m}<=20),fsum(delta) filter({m}<=20),fsum(cash) filter({m}<=20),
          fsum(r/n),fsum(delta/n),fsum(cash/n) from j group by all order by t,ticker""").fetchall()
        for t,name,n,k,missing,unknown,px,diff,cash,pr,dr,cr in data:
            cells.append(dict(method=m,t=t,ticker=name,n=n,seats=k,missing=missing,cash_gaps=unknown,
                px_top=5*(px or 0)/1507,px_substitute=5*(diff or 0)/1507,cash_top=5*(cash or 0)/1507,
                px_pool=100*(pr or 0)/1507,px_pool_substitute=100*(dr or 0)/1507,cash_pool=100*(cr or 0)/1507))
    save(td/'逐证券贡献.csv',cells)
    result=[]
    for v in fees:
        if v['scope']!='top20' or v['baseline']!='both' or v['segment']!='all':continue
        t=int(v['shift'])
        m=v['method']
        for subset,universe in [('all_hints',[r['ticker'] for r in stats]),('most_seats',focus),('cclp',['CCLP']),('mcep',['MCEP'])]:
            a=[r for r in cells if r['t']==t and r['method']==m and r['ticker'] in universe]
            for scenario,pre in [('original','orig_'),('substitution','')]:
                selected=fsum(x['px_top']+x['cash_top']+(0 if pre else x['px_substitute']) for x in a)
                base=fsum(x['px_pool']+x['cash_pool']+(0 if pre else x['px_pool_substitute']) for x in a)
                net=selected-base
                out=dict(method=m,t=t,subset=subset,scenario=scenario,seats=sum(x['seats'] for x in a),selected=selected,pool=base,net=net)
                for b in ('lo','hi'):
                    out['prior_'+b]=float(v[pre+'other25_pp_'+b])
                    out['residual_'+b]=out['prior_'+b]-net
                result.append(out)
    check(len(result)==32 and len(cells)==60,'scope')
    save(td/'两侧贡献归因.csv',result)
    return pins,dict(names=15,selected=sum(int(r['trend'])+int(r['reversal'])>0 for r in stats),up=157,down=206,
               indicators=12779,affected_days=1508,paired_days=1507,not_a_reselection=True)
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

