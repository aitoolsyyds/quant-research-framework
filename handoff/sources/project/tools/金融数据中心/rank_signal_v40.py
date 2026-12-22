"""Exploratory cross-sectional ranks on frozen signals, with coverage separate. No holdout outcomes."""
import csv,math
from collections import defaultdict
from itertools import groupby
from statistics import mean,stdev
from tempfile import TemporaryDirectory
from pathlib import Path
from returns_v40 import M,check,guard,external_output_lock,connect,read,write,now,sha,METHODS
from breadth_v40 import rows,X
from stress_all_v40 import prepare
from coverage_layers_v321 import METAS,RANKS,BASE,H,PANEL,RESULT,LAST,CHANGE,attach

CODE=Path(__file__).resolve()
OUT=X/('全榜秩相关-'+sha(CODE)[:12])

def scores(db,pins):
    def pin(f,h):
        check(sha(f)==h,f)
        pins[str(f)]=h
        return str(f)
    def piece(f,name):
        return pin(f.parent/name,read(f)['files'][name])
    for meta in [RANKS,H,PANEL,RESULT,LAST,CHANGE]:
        pin(meta,METAS[meta])
        check(not read(meta).get('returns_read'),'signal only')
    years=[str(i) for i in range(2015,2021)]
    for y in years:
        doc=BASE/y/'核对.json'
        pin(doc,read(H)['parts'][y])
        piece(doc,'每日诊断.parquet')
        piece(PANEL,y+'每日.parquet')
    piece(RESULT,'patch.parquet')
    db.read_parquet(piece(RANKS,'月末全榜.parquet')).create_view('annual')
    db.read_parquet([piece(m,'重排全池.parquet') for m in (LAST,CHANGE)]).create_view('overrides0')
    # The legacy attach helper names its daily source src.
    q=db.execute
    q('alter table src rename to outcomes')
    attach(db,'short',years)
    q("""create temp table signals as
      with m as (select 'long' lane,d::date d,sid,ticker_hint ticker,cm_pct,cg_pct,eq_pct
            from annual where d between '2015-01-01' and '2020-12-31' and eq_rank is not null),
        s as (select 'short' lane,b.d::date d,b.sid,b.ticker_hint ticker,
              if(o.sid is null,b.up_pct,o.rise_pct) up_r_pct,
              if(o.sid is null,b.down_pct,o.fall_pct) down_r_pct
              from board b left join overrides0 o using(d,sid)),
        raw_scores as (select * from m union all by name select * from s),
        joined as (select p.lane,p.d,p.sid,p.cm,p.cg,p.eq,p.up_r,p.down_r,
            cm_pct,cg_pct,eq_pct,up_r_pct,down_r_pct,o.ret
            from pool p join raw_scores using(lane,d,sid,ticker) join outcomes o using(lane,d,sid))
        select d,sid,method,pos,score,ret from joined
        unpivot ((pos,score) for method in ((cm,cm_pct) as cm,(cg,cg_pct) as cg,
          (eq,eq_pct) as eq,(up_r,up_r_pct) as up_r,(down_r,down_r_pct) as down_r))""")
    counts=q("""with t as (select *,row_number() over(partition by d,method order by score desc,sid) recomputed
          from signals) select count(*),countif(not isfinite(score) or not score between 0 and 100.0001),
          countif(pos<>recomputed),countif(year(d)>2020) from t""").fetchall()
    check(counts==[(27698*3+2462365*2,0,0,0)],str(counts))

def calculate(db,td):
    q=db.execute
    q("""create temp table pairs as with ranks0 as (
       select *,2*rank() over(partition by method,d order by score)+count(*) over(partition by method,d,score)-1 as x,
            2*rank() over(partition by method,d order by ret)+count(*) over(partition by method,d,ret)-1 as y
       from signals where ret is not null)
       select method,d,count(*) priced,corr(x,y) ic from ranks0 group by method,d""")
    q("""copy (with g as (select d,method,count(*) n,count(distinct score) distinct_scores,
            countif(ret is null) missing from signals group by method,d)
        select g.*,p.priced,p.ic from g join pairs p using(d,method) order by method,d)
        to ? (format csv,header)""",[str(td/'逐期秩相关.csv')])
    # Read raw pairs and use an independent tie-aware Python calculation for each date.
    ref={(r['method'],r['d']):r for r in rows(td/'逐期秩相关.csv')}
    check(len(ref)==3226,'periods')
    stream=q('select method,d,score,ret from signals order by method,d')
    def batches():
        while batch:=stream.fetchmany(32768):yield from batch
    samples=defaultdict(list)
    for (k,d),pairs in groupby(batches(),key=lambda x:x[:2]):
        values=list(pairs)
        saved=ref.pop((k,str(d)))
        keep=[(a,b) for _,_,a,b in values if b is not None]
        n=len(keep)
        check(len(values)==int(saved['n'])==n+int(saved['missing']) and n==int(saved['priced']),'denominator')
        ic=rankcorr(keep)
        check(abs(ic-float(saved['ic']))<1e-11,'IC')
        samples[k].append((d,ic,n,len(values)))
    check(not ref,'period coverage')
    with (td/'分段秩相关.csv').open('w',newline='') as f:
        w=csv.writer(f)
        w.writerow('method segment periods mean_ic sd_ic mean_over_sd positive_periods priced total'.split())
        for k,series in samples.items():
            split=len(series)//2
            groups={'全段':series,'前半':series[:split],'后半':series[split:]}
            for year in range(2015,2021):groups[str(year)]=[r for r in series if r[0].year==year]
            for seg,g in groups.items():
                vals=[r[1] for r in g]
                w.writerow([k,seg,len(g),mean(vals),stdev(vals),mean(vals)/stdev(vals),sum(t>0 for t in vals),
                     sum(t[2] for t in g),sum(t[3] for t in g)])
    check(all(t[0]==u[0] and abs(t[1]+u[1])<1e-10 for t,u in zip(samples['up_r'],samples['down_r'],strict=True)),'ROC opposite')

def rankcorr(pairs):
    def ranks(seq):
        result={}
        pos=0
        for value,it in groupby(sorted(seq)):
            size=sum(1 for _ in it)
            result[value]=2*pos+size-len(seq)
            pos+=size
        return [result[t] for t in seq]
    x,y=map(ranks,zip(*pairs))
    return sum(a*b for a,b in zip(x,y))/math.sqrt(sum(a*a for a in x)*sum(b*b for b in y))

if __name__=='__main__':
    guard(OUT,6<<30)
    with external_output_lock(M/'V4.0.lock'),connect() as db:
        pins=prepare(db)
        if not OUT.exists():
            with TemporaryDirectory(dir=X) as tmp:
                td=Path(tmp)
                scores(db,pins)
                calculate(db,td)
                (td/CODE.name).write_bytes(CODE.read_bytes())
                write(td/'复验.json',dict(at=now(),pins=pins,formal=False,grade='C',
                   note='使用冻结百分位及可计开盘价格变化，同日内并列取平均秩。仅有价配对计算相关，缺价保留计数。各期等权，标准差使用样本口径，比值未年化。非完整总回报、独立性检验或正式有效性证据。',
                   files={p.name:sha(p) for p in td.iterdir()}))
                guard(OUT)
                td.rename(OUT)
        doc=read(OUT/'复验.json')
        check(all(sha(Path(k))==v for k,v in doc['pins'].items()) and all(sha(OUT/f)==v for f,v in doc['files'].items()),'readback')
        print(OUT,sha(OUT/'复验.json'))
        for r in rows(OUT/'分段秩相关.csv'):
            if r['segment'] in ('全段','前半','后半'):print(r['method'],r['segment'],round(float(r['mean_ic']),5),r['positive_periods'])

