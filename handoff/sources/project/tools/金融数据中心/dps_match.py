"""Compare period sums only as leads. Do not infer ex-date from filing periods."""
from distributions import *
def run():
    guard(Q)
    ref=read(O/'05_检索与数据接口/候选目录.json')
    facts=read(Q/'sec_dps.json')
    check(sha(Path(ref['path']))==ref['sha256'] and sha(Path(facts['file']))==facts['sha256'],'drift')
    with connect() as db:
        q=db.execute
        q(f"""attach '{ref['path']}' as src (read_only)""")
        q("set search_path='src.candidate,main'")
        q(f"create temp table facts as select row_number() over () id,* from read_parquet('{facts['file']}')")
        q("""create temp table issuers as select ticker,permaticker,category,regexp_extract(secfilings,'CIK=([0-9]{10})',1) cik,
          count(*) over(partition by cik) classes from tickers where "table"='stocks'""")
        q("""create temp table flows as with timeline as (
          select ticker,date,action,value,product(if(action='split',value::double,1)) over
          (partition by ticker order by date desc range between unbounded preceding and current row) cumulative
          from actions where action in ('split','dividend'))
          select ticker,date,value::double* cumulative nominal from timeline where action='dividend'""")
        q("""create temp table rebased as select ticker,date,product(value::double) over
          (partition by ticker order by date desc) later from actions where action='split'""")
        q("""create temp table checkable as select f.*,i.ticker,i.permaticker,i.category from facts f join issuers i using(cik)
          where i.classes=1 and i.category='Domestic Common Stock' and f.unit='USD/shares' and f.period_start is not null
          and f.filed>=f.period_end and f.period_start<=f.period_end and f.cik not in (select unnest(?::varchar[]))""",[list(facts['identity_hold'])])
        q("""create temp table screened as with sums as (
          select f.id,count(v.date) n,sum(v.nominal) total from checkable f left join flows v on f.ticker=v.ticker
          and v.date between f.period_start and f.period_end group by f.id),
          overlap as (select distinct f.id from checkable f join rebased b on f.ticker=b.ticker and b.date between f.period_start and f.filed)
          select f.*,s.n,s.total,case when o.id is not null then 'SPLIT_WINDOW' when s.n=0 then 'NO_EVENT'
          when abs(s.total-try_cast(f.amount as double))<=0.00001 then 'AMOUNT_ALIGNED' else 'PERIOD_REVIEW' end comparison,
          'HOLD' eligibility from checkable f join sums s using(id) left join overlap o using(id)""")
        counts=q('select comparison,count(*) from screened group by 1 order by 1').fetchall()
        check(sum(n for _,n in counts)==q('select count(distinct id) from checkable').fetchone()[0],'lost')
        p=Q/'dps_periods.parquet'
        tmp=p.with_suffix('.part')
        guard(p)
        q(f"copy (select * exclude(id) from screened order by cik,accession,period_end,period_start,tag) to '{tmp}' (format parquet)")
        check(q(f"select count(*) from read_parquet('{tmp}')").fetchone()==q('select count(*) from checkable').fetchone(),'roundtrip')
        tmp.replace(p)
        report=dict(at=now(),catalog=ref['sha256'],status='PARTIAL',source=sha(Q/'sec_dps.json'),source_rows=facts['facts'],groups=counts,not_screened=facts['facts']-sum(n for _,n in counts),file=str(p),sha256=sha(p),scope='Single master domestic common USD/share only. Ex-date sums scaled by subsequent splits, including same day which is held for review. Payment and declaration periods differ from ex dates. No historical eligibility inferred.')
        write(Q/'Q09_dps_periods.json',report)
        print(counts,report['not_screened'])
if __name__=='__main__':
    guard()
    with external_output_lock(M/'跨表.lock'):run()
