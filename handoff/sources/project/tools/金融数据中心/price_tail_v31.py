"""Trace extreme historical NATR and ROC. No outlier-based correction or exclusion."""
from pathlib import Path
from diagnostic_v31 import M, PINS, source, run, check, pin, read
from check_price_v31 import AUDIT, CAT, INDEX, ROC, NATR, CAL
from research_quote_windows import REPORT as LEDGER

PRICE=M/'V3.1研究分级/3ea7b9516f1aa691/历史行情与算术复验.json'
PINS.update({PRICE:'8ab0b8ce99d5083def27e3378404653b728f80965b4b1e73d253a4d7dc9ffe9e',
    LEDGER:'dc6800f2d1e24bbbee61c48ccc048fe2d78ab1fc9a4817a52ab06509fdf3322f'})


def prepare(db):
    q=db.execute
    bound=read(PRICE)['pins']
    paths=[]
    for y,h in read(LEDGER)['parts'].items():
        p=LEDGER.parent/y/'核对.json'
        pin(p,h)
        paths.append(pin(p.parent/'观察风险.parquet',read(p)['files']['观察风险.parquet']))
    db.read_parquet(paths).create_view('risks')
    for src,name in [(NATR,'na'),(ROC,'ro')]:
        paths=[pin(Path(p),h) for p,h in q('select result,result_sha256 from read_parquet(?) where source=?',[str(INDEX),src]).fetchall()]
        check(len(paths)==132 and all(bound[p]==PINS[Path(p)] for p in paths),'scope')
        db.read_parquet(paths).create_view(name)
    manifest=Path(read(CAT)['price']['path'])
    pin(manifest,bound[str(manifest)])
    db.read_parquet([pin(Path(k['path']),bound[k['path']]) for k in read(manifest)['partitions']]).create_view('quotes')
    q("""create temp table tail as select substr(security_id,10)::bigint id,observation_date d,
        modeled_natr_pct v, seed_date seed,prefix_sessions n,atr,close from na where modeled_natr_pct>1000""")
    q("""create temp table cal as select session_date d,row_number() over(order by session_date) k
        from read_csv(?,all_varchar=true)""",[str(CAL)])
    q("""create temp table extremes as select * from quotes where permaticker in
        (select id from tail union select substr(security_id,10)::bigint from ro where modeled_roc_pct>1000)""")
    q("""create temp table terms as with raw as (select x.permaticker id,x.date::varchar dt,x.ticker,
          x.high,x.low,x.close as historical_px,x.closeunadj,x.source_row_id,c.k,
          lag(x.close) over(partition by permaticker order by x.date) prev
          from extremes x join cal c on c.d=x.date::varchar),
        pieces as (select t.*,r.* exclude(id),c.k-r.k age,
          greatest(r.high,r.prev)-least(r.low,r.prev) tr
          from raw r join tail t on t.id=r.id and r.dt>t.seed and r.dt<=t.d join cal c on c.d=t.d)
        select *,tr/14*pow(13.0/14,least(age,n-15)) contribution
        from pieces""")
    q("""create temp table attrib as with agg as (
       select id,d,count(*) windows,sum(contribution) rebuilt,sum(contribution) filter(age>=14) past14,
       arg_max(dt,contribution) peak_dt,max(contribution) largest from terms group by 1,2)
       select a.*,t.ticker,t.seed,t.n,t.v,t.atr,t.close,t.high,t.low,t.prev,t.source_row_id,
          t.historical_px peak_adj,t.closeunadj peak_raw,s.b_risk,s.issue,s.b_change,
          false released from agg a join terms t on a.id=t.id and a.d=t.d and a.peak_dt=t.dt
          join risks s on s.id=a.id and s.d=a.d and not s.monthly""")
    check(q("""select count(*),count(distinct(id,d)),count(distinct id),
        countif(windows<>n-1 or abs(rebuilt-atr)>1e-11+1e-12*abs(atr) or not isfinite(rebuilt))
        from attrib""").fetchone()==(188,188,3,0),'decomposition')
    q("""create temp table growth as select r.security_id,r.observation_date,r.lag_day,r.modeled_roc_pct,
       a.ticker former,b.ticker last_ticker,a.close start_px,b.close end_px,a.closeunadj raw_start,
       b.closeunadj raw_end,a.source_row_id first_row,b.source_row_id last_row,
       s.a_risk,s.issue,s.a_change,false released
       from ro r join risks s on 'SHARADAR:'||s.id=r.security_id and s.d=r.observation_date and not s.monthly
       join extremes a on a.permaticker=s.id and a.date=r.lag_day::date and a.source_row_id=r.lag_source_row_id
       join extremes b on b.permaticker=s.id and b.date=s.d::date and b.source_row_id=r.current_source_row_id
       where r.modeled_roc_pct>1000""")
    check(q('select count(*),count(distinct(security_id,observation_date)) from growth').fetchone()==(140,140),'ROC')
    return dict(threshold_pct=1000,natr=[list(x) for x in q("""select id,count(*),max(v),min(past14/rebuilt),
        max(past14/rebuilt),countif(b_risk&16>0) from attrib group by 1 order by 1""").fetchall()],
        natr_columns=['id','keys','peak_pct','min_fraction_older_than_14','max_fraction_older_than_14','large_reference_diff'],
        roc=list(q("select count(*),count(distinct security_id),countif(a_risk&16>0) from growth").fetchone()),
        roc_columns=['keys','securities','large_reference_diff']),[
        ('风险递推来源','attrib','id,d'),('ROC两端行情','growth','security_id,observation_date')]


if __name__=='__main__':
    run(__file__,'极端行情输入追查','仅作诊断的尾部抽取，阈值不参与排名或入选。未验证公司行动与复权，历史价格差异提示不是错误结论。',prepare)
