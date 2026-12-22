"""Replay every quoted close against subsequent share splits, by snapshot symbol."""
from quality import Q,old
from center import O,M,guard,read,write,sha,check,now,external_output_lock
from normalize import connect
from pathlib import Path

def run():
    guard(Q,8*10**9)
    ref=read(O/'05_检索与数据接口/候选目录.json')
    check(sha(Path(ref['path']))==ref['sha256'],'catalog drift')
    kibot=old/'kibot.parquet'
    meta=read(M/'当前执行状态.json')
    results={}
    with connect() as db:
        q=db.execute
        q(f"""attach '{ref['path']}' as src (read_only)""")
        q("set search_path='src.candidate,main'")
        q(f"create temp view other as select ticker,date,cl from read_parquet('{kibot}')")
        for table in ('funds','stocks'):
            guard(Q,4*10**9)
            q(f"""create or replace temp table bounds as select ticker,max(date) final_day from {table} group by 1""")
            q("""create or replace temp table ratios as select ticker,date split_day,
                product(value::double) over(partition by ticker order by date desc) factor
                from actions join bounds using(ticker) where action='split' and date<=final_day""")
            check(not q("select * from ratios where factor<=0 or not isfinite(factor)").fetchone(),'ratio')
            excluded=q("select count(*) from actions join bounds using(ticker) where action='split' and date>final_day").fetchone()[0]
            q(f"""create or replace temp table screened as with joined as (
              select b.ticker,b.date,b.close::double px,b.closeunadj::double raw,r.split_day,coalesce(r.factor,1) factor
              from {table} b asof left join ratios r on b.ticker=r.ticker and b.date<r.split_day),
              delta as (select *,raw/factor reconstructed,abs(px*factor-raw) err from joined)
              select *,case when least(px,raw)<=0 or err is null then 'BAD_PRICE'
              when err<=0.0005*(1+factor)+1e-12*abs(raw) then 'WITHIN_SCREEN'
              when err>0.01*raw then 'ABOVE_ONE_PERCENT' else 'OTHER_RESIDUAL' end state from delta""")
            counts=dict(q('select state,count(*) from screened group by 1').fetchall())
            check(sum(counts.values())==meta['tables'][table]['rows'],'coverage')
            if table=='stocks':
                check(q("""select ticker,countif(state<>'WITHIN_SCREEN') from screened where ticker in ('HEI','HEI.A') and date>='2012-12-01' group by 1 order by 1""").fetchall()==[('HEI',0),('HEI.A',1402)],'anchor')
            q("""create or replace temp table grouped as select ticker,split_day,factor,state,min(date) first_day,max(date) last_day,count(*) n
                from screened group by all""")
            q("""create or replace temp table alerts as select s.*,k.cl kibot,
              case when k.cl is null then 'NO_MATCH' when k.cl<=0 then 'NONPOSITIVE'
              when abs(k.cl-px)<=0.01 and abs(k.cl-reconstructed)<=0.01 then 'BOTH'
              when abs(k.cl-px)<=0.01 then 'VENDOR_ONLY'
              when abs(k.cl-reconstructed)<=0.01 then 'RECONSTRUCTION_ONLY'
              else 'NEITHER' end comparison, 'HOLD' eligibility
              from screened s left join other k on s.ticker=k.ticker and s.date=k.date and ?='stocks'
              where s.state<>'WITHIN_SCREEN'""",[table])
            compare=dict(q("select comparison,count(*) from alerts group by 1").fetchall())
            check(sum(compare.values())+counts.get('WITHIN_SCREEN',0)==sum(counts.values()),'join')
            files={}
            for label in ('grouped','alerts'):
                dest=Q/f'{table}_basis_{label}.parquet'
                tmp=dest.with_suffix('.part')
                guard(dest)
                q(f"copy (select * from {label} order by ticker,2) to '{tmp}' (format parquet,compression zstd)")
                for x,y in [(label,f"read_parquet('{tmp}')"),(f"read_parquet('{tmp}')",label)]:
                    check(not q(f'select * from {x} except all select * from {y}').fetchone(),'readback')
                tmp.replace(dest)
                files[str(dest)]=sha(dest)
            symbols=q("select count(distinct ticker),count(distinct ticker) filter(state='ABOVE_ONE_PERCENT') from alerts").fetchone()
            results[table]=dict(counts=counts,excluded_after_last_quote=excluded,comparison=compare,files=files,alert_symbols=symbols[0],large_alert_symbols=symbols[1])
            print(table,counts,compare,symbols,excluded,flush=True)
        write(Q/'Q08_price_basis.json',dict(at=now(),catalog=ref['sha256'],status='PARTIAL',kibot_sha=sha(kibot),results=results,
          scope='All prices compared to unadjusted close divided by subsequent split product through last quoted day, excluding ex-date itself. Absolute sensitivity 0.0005 per price. Cross-source by symbol/date within 0.01 for stocks only. No historical identity, split vintage or source accuracy assumed.'))
if __name__=='__main__':
    guard()
    with external_output_lock(M/'跨表.lock'):run()
