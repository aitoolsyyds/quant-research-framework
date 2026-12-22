"""Full event replay from daily quotes. No return labels or trading signals."""
from center import guard,O,M,now,read,write,sha,check,external_output_lock
from quality import Q
from normalize import connect
from pathlib import Path

def run():
    guard(Q)
    ref=read(O/'05_检索与数据接口/候选目录.json')
    check(sha(Path(ref['path']))==ref['sha256'],'catalog drift')
    with connect() as db:
        q=db.execute
        q(f"""attach '{ref['path']}' as archive (read_only)""")
        q("set search_path='archive.candidate,main'")
        q("""create temp table ev as select ticker,date,
             countif(action='dividend') cash_n,countif(action='spinoffdividend') spin_n,
             sum(if(action='dividend',value::double,0)) cash,
             sum(if(action='spinoffdividend',value::double,0)) spin,
             max(if(action='split',value::double,null)) split_ratio,
             max(if(action='adrratiosplit',value::double,null)) adr_ratio
             from actions where action in ('dividend','spinoffdividend','split','adrratiosplit') group by all""")
        for table in ('stocks','funds'):
            q(f"""create temp table {table}_pairs as
              with bars as (select ticker,date,close::double px,closeadj::double adj,closeunadj::double raw from {table}),
              pairs as (select *,lag(date) over w prior_day,lag(px) over w prev_px,lag(adj) over w prev_adj,lag(raw) over w prev_raw
              from bars window w as (partition by ticker order by date))
              select '{table}' product,* from pairs semi join ev using(ticker,date)""")
        q("""create temp table replay as
            with joined as (select * from ev left join (select * from stocks_pairs union all select * from funds_pairs) using(ticker,date)),
            measures as (select *,prev_raw*px/nullif(prev_px*raw,0) implied_split,
            prev_px-prev_adj*px/nullif(adj,0) implied_cash_prior,
            prev_px*adj/nullif(prev_adj,0)-px implied_cash_ex,
            adj*(prev_px-cash)/nullif(px,0)-prev_adj residual_prior,
            adj*prev_px/nullif(px+cash,0)-prev_adj residual_ex
            from joined)
            select *,case when cash_n=0 then 'NA' when product is null then 'NO_BAR' when prior_day is null then 'NO_PRIOR'
            when least(px,prev_px,adj,prev_adj)<=0 or residual_prior is null or residual_ex is null then 'PRICE_REVIEW'
            when spin_n>0 or split_ratio is not null or adr_ratio is not null then 'JOINT_EVENT'
            when cash=0 then 'ZERO_CASH'
            when cash>=prev_px then 'LARGE_CASH'
            when abs(residual_prior)<=0.001 and abs(residual_ex)<=0.001 then 'BOTH'
            when abs(residual_prior)<=0.001 then 'PRIOR_ONLY'
            when abs(residual_ex)<=0.001 then 'EX_ONLY'
            else 'RESIDUAL' end cash_screen,
            case when split_ratio is null then 'NA' when product is null then 'NO_BAR'
            when prior_day is null then 'NO_PRIOR' when implied_split is null then 'PRICE_REVIEW'
            when abs(implied_split/split_ratio-1)<=0.02 then 'WITHIN_SCREEN' else 'RESIDUAL' end split_screen,
            'HOLD' eligibility from measures""")
        counts=q("""select sum(cash_n),sum(spin_n),count(split_ratio),count(adr_ratio),count(*) from replay""").fetchone()
        actual=q("""select countif(action='dividend'),countif(action='spinoffdividend'),countif(action='split'),countif(action='adrratiosplit'),count(distinct(ticker,date)) from actions where action in ('dividend','spinoffdividend','split','adrratiosplit')""").fetchone()
        check(actual==counts,'coverage')
        path=Q/'distributions.parquet'
        tmp=path.with_suffix('.part')
        guard(path)
        q(f"copy (select * from replay order by ticker,date) to '{tmp}' (format parquet, compression zstd)")
        for a,b in [('replay',f"read_parquet('{tmp}')"),(f"read_parquet('{tmp}')",'replay')]:
            check(not q(f'select * from {a} except all select * from {b}').fetchone(),'readback')
        def summary(col):
            return dict(q(f"select {col},count(*) from replay where {col}<>'NA' group by 1 order by 1").fetchall())
        cash=summary('cash_screen')
        split=summary('split_screen')
        check(sum(cash.values())==counts[0] and sum(split.values())==counts[2],'classification')
        check(q("select count(*) from replay where ticker='DXF' and date='2024-12-04' and split_screen='WITHIN_SCREEN' and adr_ratio=125 and split_ratio=0.008").fetchone()[0]==1,'ADR double count')
        tmp.replace(path)
        report=dict(at=now(),catalog=ref['sha256'],file=str(path),sha256=sha(path),status='PARTIAL',
            rows=dict(zip(['dividend','spinoffdividend','split','adrratiosplit','event_days'],counts)),
            cash=cash,split=split,scope='Same-source screen only. Prior-close deduction and ex-date reinvestment tested separately with absolute 0.001 tolerance on prior adjusted price. Split relative tolerance 2%. ADR ratio never multiplied into share count. No automatic release.')
        write(Q/'Q08_distributions.json',report)
        print(counts,cash,split)
if __name__=='__main__':
    guard()
    with external_output_lock(M/'跨表.lock'):run()
