"""Attribute the existing price contributions. Never rank again or impute missing returns."""
from pathlib import Path
from tempfile import TemporaryDirectory
from collections import defaultdict
from math import fsum
from returns_v40 import M,guard,check,external_output_lock,connect,read,write,now,sha
from verify_returns_v40 import X
from stress_all_v40 import prepare,OUT as S
from industry_v40 import OUT as I
CODE=Path(__file__).resolve()
OUT=X/('长线选股归因-'+sha(CODE)[:12])
NOTE='开发段 C 级。固定前20只与事后前20%分别核对。未扣费已知价格贡献，非总回报。分组含自身，稀疏组会机械压缩组内差，资产规模不等于市值。'
def run(db,td):
    pins=prepare(db)
    for folder,digest,filename in [(I,'75c47d4fd2d69b2b2444b02856614290fa3569c400cd7b6783f6415ade6fa8f1','历史行业及资产规模.parquet'),
        (S,'b5a6f63cca05022b6da04ed48abffbcbc36620ba517c507a13e55010bf2f4b93','逐期压力.csv')]:
        f=folder/'复验.json'
        check(sha(f)==digest,f)
        p=folder/filename
        check(sha(p)==read(f)['files'][filename],p)
        pins[str(f)]=digest
        pins[str(p)]=sha(p)
    db.read_csv(str(S/'逐期压力.csv')).create_view('ref')
    db.read_parquet(str(I/'历史行业及资产规模.parquet')).create_view('ind')
    q=db.execute
    q("""create temp table matched as select i.*,s.ret from ind i join src s using(d,sid,cm,cg,eq) where s.lane='long'""")
    check(q("select count(*),count(distinct (d,sid)),count(distinct d) from matched").fetchall()==[(27698,27698,70)],'pool')
    q("""create temp table ranked as select d,sid,tier,scored_n n,method,scope,pos,ret,
       if(scope='top20',20,(scored_n+4)//5) k,sic2,size_band,
       sic2||'/'||size_band joint,sic2||'/'||tier industry_liquidity,
       sic2||'/'||size_band||'/'||tier joint_liquidity
       from matched unpivot(pos for method in(cm,cg,eq))
       cross join (values ('top20'),('fifth')) a(scope)""")
    q("""create temp table cells as select d,method,scope,n,k,control,cell,
      count(*) ng,countif(pos<=k) kg,countif(ret is null) miss,countif(pos<=k and ret is null) miss_k,
      fsum(ret) sum_all,fsum(ret) filter(pos<=k) sum_pick
      from ranked unpivot(cell for control in(sic2,size_band,joint,industry_liquidity,joint_liquidity))
      group by all""")
    # Sum known legs only. Missing weights are carried separately with the original denominators.
    q("""create temp table attribution as select *,
       coalesce(sum_pick,0)/k-coalesce(sum_all,0)/ng*kg/k within_group,
       coalesce(sum_all,0)/ng*(kg/k-ng/n) mix,
       miss_k*abs(1/k-kg/k/ng)+(miss-miss_k)*kg/k/ng unresolved_abs_weight
       from cells""")
    q("""create temp table periods as select method,scope,d,control,n,k,
       sum(ng) base_count,sum(kg) selected_count,sum(miss) miss_pool,sum(miss_k) miss_top,
       sum(kg) filter(ng=1) singleton,sum(kg) filter(ng=kg) fully_selected,
       sum(kg) filter(ng<5) small_cell,
       fsum(within_group) stock,fsum(mix) composition,fsum(unresolved_abs_weight) unknown,
       fsum(within_group) filter(ng>=5) broad_cells,
       fsum(within_group) filter(ends_with(cell,'/higher')) higher,
       fsum(within_group) filter(ends_with(cell,'/low')) low
       from attribution group by all""")
    check(q("""select count(*),countif((p.base_count=r.n and p.n=r.n and p.selected_count=r.k and p.k=r.k
        and p.miss_pool=r.miss_pool and p.miss_top=r.miss_top
        and abs(p.stock+p.composition-r.price_diff)<1e-11) is not true)
        from periods p left join ref r using(method,scope,d)""").fetchall()==[(2100,0)],'prior reconciliation')
    verify(db)
    q("""create temp table summary as select method,scope,control,count(*) n_months,
        avg(stock+composition)*100 total_pp,avg(stock)*100 stock_pp,avg(composition)*100 mix_pp,
        countif(stock>1e-12) wins,avg(stock) filter(year(d)<2018)*100 early_pp,
        avg(stock) filter(year(d)>=2018)*100 late_pp,
        avg(unknown)*100 abs_missing_pct,avg(coalesce(fully_selected,0)/k)*100 no_other_pct,
        avg(coalesce(small_cell,0)/k)*100 small_pct,avg(broad_cells)*100 broad_pp,
        avg(higher)*100 higher_pp,avg(low)*100 low_pp from periods group by all""")
    for name,table in [('分组归因','attribution'),('逐月归因','periods'),('归因汇总','summary')]:
        q('copy (select * from '+table+' order by all) to ? (format csv,header)',[str(td/(name+'.csv'))])
    return pins,dict(periods=2100,months=70,keys=27698,independent='row weights vs grouped sums',methods=3,scopes=2,controls=5)

def verify(db):
    data=defaultdict(list)
    for row in db.execute("select d,scored_n,cm,cg,eq,sic2,size_band,tier,ret from matched").fetchall():
        data[row[0]].append(row[1:])
    periods={(a,b,c,e):(x,y,z) for a,b,c,e,x,y,z in db.execute(
        "select d,method,scope,control,stock,composition,unknown from periods").fetchall()}
    for d,rs in data.items():
        n=len(rs)
        check(all(r[0]==n for r in rs),'universe')
        for idx,method in enumerate(['cm','cg','eq'],1):
            check(sorted(r[idx] for r in rs)==list(range(1,n+1)),'ranks')
            for scope,k in [('top20',20),('fifth',(n+4)//5)]:
                for label,cols in [('sic2',(4,)),('size_band',(5,)),('joint',(4,5)),('industry_liquidity',(4,6)),('joint_liquidity',(4,5,6))]:
                    gs=defaultdict(list)
                    for r in rs:
                        gs[tuple(r[j] for j in cols)].append((int(r[idx]<=k)/k,r[-1]))
                    stock,mix,unknown=[],[],[]
                    for group in gs.values():
                        w=fsum(t[0] for t in group)/len(group)
                        for weight,ret in group:
                            if ret is None:
                                unknown.append(abs(weight-w))
                            else:
                                stock.append(ret*(weight-w))
                                mix.append(ret*(w-1/n))
                    prior=periods.pop((d,method,scope,label))
                    check(all(abs(fsum(a)-b)<1e-11 for a,b in zip((stock,mix,unknown),prior)),d)
    check(not periods,'unmatched')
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

