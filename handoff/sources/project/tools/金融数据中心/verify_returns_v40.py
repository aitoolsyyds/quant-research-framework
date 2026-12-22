"""Reconcile frozen rows to source quotes, date evidence and independently aggregated price changes."""
from returns_v40 import OUT,M,ROOT,F,METHODS,connect,read,write,sha,check,guard,external_output_lock,now
import csv,math,statistics
from collections import defaultdict,Counter
from pathlib import Path
from tempfile import TemporaryDirectory
CODE=Path(__file__).resolve()
X=OUT/'4e52778143f50212'
L=F.parent

def verify(db,td):
    meta=X/'运行回执.json'
    check(sha(meta)=='29cf0a5622d2e8a062cb635c65389a80d3b51a2c647319e54b97879e607db1dc','receipt')
    doc=read(meta)
    for p,h in doc['pins'].items():
        check(sha(Path(p))==h,p)
    for f,h in doc['files'].items():
        check(sha(X/f)==h,f)
    timing=L/'开盘与事件时钟.json'
    check(sha(timing)=='b7f7bc7185f34013c94abaea19326a6f548cf3277c7a92bedf7bea304180e47e','timing')
    refs=[]
    for y in range(2015,2021):
        p=L/str(y)/'核对.json'
        check(sha(p)==read(timing)['parts'][str(y)],str(y))
        f=p.parent/'日期证据.parquet'
        check(sha(f)==read(p)['files'][f.name],str(f))
        refs.append(str(f))
    q=db.execute
    q("set timezone='America/New_York'")
    db.read_parquet(refs).create_view('ref')
    db.read_parquet(str(X/'同池逐股.parquet')).create_view('p')
    db.read_parquet(str(F/'开发段固定名单.parquet')).create_view('f')
    db.read_csv(str(F/'开发段日期与分母.csv')).create_view('dt')
    db.read_csv(str(X/'前20逐股.csv')).create_view('top20')
    db.read_parquet([s for s in doc['pins'] if '/stocks/' in s and s.endswith('.parquet')],hive_partitioning=False).create_view('source')
    q("""create temp table orig as select lane,d,sid,ticker,entry::date en,endpoint::date ex,cm,cg,eq,up_r,down_r
          from f join dt using(lane,d) where horizon=1 and scored""")
    cols='lane,d,sid,ticker,en,ex,cm,cg,eq,up_r,down_r'
    check(q(f"select count(*) from (select * from orig except all select {cols} from p)").fetchone()==(0,),'universe')
    q("""create temp table dates_ref as select 'SHARADAR:'||sid as sid,d as dt,min(cmp) cmp, bool_or(primary_zero) vz
       from ref where d between '2015-01-01' and '2020-12-31' group by 1,2""")
    q("""create temp table src as select ticker,date::date dt,open::double price,volume::double vol
       from source where date between '2015-01-01' and '2020-12-31'""")
    q("""create temp table verified as select p.*,r.cmp cmp1,s.cmp cmp2,
       case when status='OK' then (b.price-a.price)/a.price end gain,
       (a.price is not distinct from op1 and b.price is not distinct from op2 and a.vol is not distinct from vol1
        and b.vol is not distinct from vol2 and (a.vol=0) is not distinct from r.vz
        and (b.vol=0) is not distinct from s.vz) matches_source
       from p left join src a on p.en=a.dt and p.ticker=a.ticker
       left join src b on p.ex=b.dt and p.ticker=b.ticker
       left join dates_ref r on p.en=r.dt and p.sid=r.sid
       left join dates_ref s on p.ex=s.dt and p.sid=s.sid""")
    counts=q("""select count(*),countif(not matches_source),countif((gain is null)<>(price_r is null)
       or abs(gain-price_r)>1e-12),countif(gain is not null) from verified""").fetchone()
    print('source',counts,flush=True)
    check(counts[:3]==(2490063,0,0),'panel source')
    q("""copy (select lane,d,sid,ticker,en,ex,op1,op2,vol1,vol2,cmp1,cmp2,status,events,price_r,
      cm,cg,eq,up_r,down_r from verified where status<>'OK' or abs(gain)>=0.5 or cmp1=3 or cmp2=3
      order by least(cm,cg,eq,up_r,down_r),d,sid) to ? (format parquet,compression zstd)""",[str(td/'重点复核.parquet')])
    rows=defaultdict(list)
    with (X/'逐期对照.csv').open() as f:
        for r in csv.DictReader(f):
            rows[r['method']].append(r)
    bases={str(d)+lane:(n,priced,total/n) for lane,d,n,priced,total in q(
       'select lane,d,count(*),count(gain),fsum(gain) from verified group by 1,2').fetchall()}
    out=[]
    for k,label in METHODS.items():
        group=defaultdict(list)
        for d,sid,pos,gain,c1,c2,status in q(f"""select d,sid,{k},gain,cmp1,cmp2,status from verified
                where {k} between 1 and 20 order by d,{k}""").fetchall():
            group[str(d)].append((sid,pos,gain,c1,c2,status))
        check(not q(f"""select d,sid,{k} from orig where {k}<=20 except all
            select d,sid,pos from top20 where method=?""",[k]).fetchall(),'ranks')
        diff=[];paired=[];cost=[];gaps=[];alltop=[];prev=set();flags=Counter()
        for r in rows[k]:
            picks=group[r['d']]
            check([a[1] for a in picks]==list(range(1,21)),'position')
            known=[z[2] for z in picks if z[2] is not None]
            n,priced,base=bases[r['d']+r['lane']]
            top=math.fsum(known)/20
            check(n==int(r['pool_n']) and priced==int(r['covered']) and len(known)==int(r['priced']),'counts')
            check(abs(base-float(r['base_part']))<1e-12 and abs(top-float(r['top_part']))<1e-12,'weights')
            diff.append(top-base)
            if len(known)==20:
                alltop.append(top)
                if n==priced:
                    paired.append(top-base)
            gaps.append((20-len(known))*(1/20-1/n)+(n-priced-20+len(known))/n)
            curr={a[0] for a in picks}
            cost.append(len(curr.symmetric_difference(prev))/20)
            prev=curr
            for sid,pos,gain,c1,c2,status in picks:
                flags[status]+=1
                if gain is not None:
                    flags['agree' if c1 in (1,2) and c2 in (1,2) else 'other']+=1
                    flags['big']+=abs(gain)>=.5
                    flags['disagree']+=3 in (c1,c2)
        cost[-1]+=1
        avg=statistics.mean
        periods=len(diff)
        cutoff=periods//2
        spread=avg(diff)
        x=dict(method=k,name=label,periods=periods,known=flags['OK'],seats=periods*20,
          full_top=len(alltop),full_top_mean=avg(alltop),pairs=len(paired),wins=sum(v>0 for v in paired),
          known_diff=spread,median_diff=statistics.median(diff),first=avg(diff[:cutoff]),second=avg(diff[cutoff:]),
          positive=sum(v>0 for v in diff),flags=dict(flags),worst_full=min(alltop),gap_effect_10pct=avg(gaps)*0.10,
          gross_traded=avg(cost),cost_10bps=avg(cost)*.001,cost_25bps=avg(cost)*.0025)
        out.append(x)
        print(label,x['positive'],x['median_diff'],x['cost_10bps'],x['cost_25bps'],x['flags'],flush=True)
    check(sum(x['seats'] for x in out)==64520,'total')
    with (td/'五榜核算.csv').open('w',newline='') as f:
        w=csv.DictWriter(f,fieldnames=list(out[0]))
        w.writeheader();w.writerows(out)
    note=['# 五种选股方法首次历史诊断','',
        '2015–2020 开发段 · Nasdaq 普通股 · 价格变化 · 未扣费 · C 级研究','',
        '月度持有一个月，日度持有一个交易日。冻结当期可评分池。前 20 各占 5%，基准等权。以下为每期算术平均。缺口保留原权重，所有百分比均不年化。','',
        '|方法|前20价格完整期的平均涨跌|完整期 / 总期|可核席位|已知贡献差（百分点）|前半 / 后半（百分点）|两侧完整时胜出期 / 可比期|',
        '|---|---:|---:|---:|---:|---:|---:|']
    for a in out:
        note.append('|{name}|{full_top_mean:+.3%}|{full_top}/{periods}|{known}/{seats}|{sp:+.3f}|{f:+.3f} / {s:+.3f}|{wins}/{pairs}|'.format(**a,sp=100*a['known_diff'],f=100*a['first'],s=100*a['second']))
    note.extend(['','各榜价格完整的日期不同，不宜按第二列直接比较。贡献差按全期计算，每期分别将已知收益之和除以原席位数和原同池数，再相减。缺口实际盈亏仍未知，完整超额和胜率不能从贡献差推出。两侧完整期太少，以上胜出次数仅用于复算。','','## 稳定性与缺口压力','',
      '|方法|贡献差为正期数|中位贡献差|缺口假设幅度 ±10% 时最大偏移|单边 10 / 25 基点的前20费用拖累|两端有同码参照且偏差不超 1% 的席位|',
      '|---|---:|---:|---:|---:|---:|'])
    for a in out:
        note.append('|{name}|{positive}/{periods}|{median_diff:+.3%}|±{gap_effect_10pct:.3%}|{cost_10bps:.3%} / {cost_25bps:.3%}|{agree}/{known}|'.format(**a,agree=a['flags']['agree']))
    note.extend(['','缺口压力仅为假设。按前 20 和基准的权重差逐股计算，未核退市损失可能远超 10%。费用按相邻名单新增和退出席位权重加首尾建仓清仓估算，忽略权重漂移，未扣基准费用，不代表实际净收益。参照为已有 Kibot 同码对照，不独立证明证券身份。','',
       '下一步优先复核影响反转的极端涨幅、零成交量、退市和并购结算。所有五项均缺完整权益及独立样本，尚不能判为有效。2021 年起未开封。分红未计入价格回报，开盘价不保证能成交。','',
       '源目录上一级包含前20逐股、同池逐股、逐期对照、分段对照及缺口分流。重点复核表保留大幅跳变、报价差异和缺失记录。'])
    (td/'五榜历史诊断.md').write_text('\n'.join(note)+'\n')
    return dict(source=sha(meta),timing=sha(timing),counts=counts,methods=out,formal=False,verified_at=now())
if __name__=='__main__':
    guard(X,5<<30)
    target=X/('独立复算-'+sha(CODE)[:12])
    with external_output_lock(M/'V4.0.lock'),connect() as db:
        if not target.exists():
            with TemporaryDirectory(dir=X) as tmp:
                td=Path(tmp)
                doc=verify(db,td)
                (td/CODE.name).write_bytes(CODE.read_bytes())
                write(td/'复验.json',dict(doc,files={p.name:sha(p) for p in td.iterdir()}))
                guard(target)
                td.rename(target)
        check(all(sha(target/name)==h for name,h in read(target/'复验.json')['files'].items()),'readback')
        print(target)
