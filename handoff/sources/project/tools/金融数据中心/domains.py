"""Cross-table checks. Structural consistency is not point-in-time evidence."""
from center import guard,O,M,ROOT,now,read,write,sha,check,external_output_lock
from quality import Q
from normalize import connect
from pathlib import Path
import sys
def run(which):
    guard(Q)
    ref=read(O/'05_检索与数据接口/候选目录.json')
    check(sha(Path(ref['path']))==ref['sha256'],'catalog drift')
    with connect() as db:
        q=db.execute
        q(f"""attach '{ref['path']}' as source_db (read_only)""")
        q("set search_path='source_db.candidate,main'")
        def report(code,sql,limit,inputs=None):
            cur=q(sql)
            result=[dict(zip([x[0] for x in cur.description],r)) for r in cur.fetchall()]
            write(Q/(code+'.json'),dict(sql=sql,at=now(),scope=limit,catalog=ref['sha256'],inputs=inputs,quality='PARTIAL',rows=result))
            print(code,str(result)[:260],flush=True)
        if 'events' in which:
            report('Q04',"""with a as (select ticker,date,countif(action='exchangeto') arrivals,countif(action='exchangefrom') departures from actions where action in ('exchangeto','exchangefrom') group by all)
            select count(*) n,countif(arrivals=1 and departures=1) paired,countif(arrivals<>1 or departures<>1) review from a""",'event pairs only, no historical universe approval')
            report('Q18',"""with history as (select ticker,date,action,lag(action) over(partition by ticker order by date,action) prev from sp500 where action in ('added','removed')) select action,count(*) n,countif(action=prev) repeated,countif(prev is null) first_events from history group by all""",'same ticker sequence only, verify index notices and identity before use')
            report('Q17',"""select formtype,count(*) n,countif(try_cast(transactiondate as date) is null) missing_or_invalid_trade_day,countif(try_cast(transactiondate as date)>date::date) after_filing_label,countif(try_cast(transactionpricepershare as double)<0) negative_price,countif(try_cast(transactionshares as double) is null) missing_shares from insiders group by all""",'compare disclosure dates and fields, not yet checked against Form 4')
            report('Q14',"""select dimension,count(*) n,countif(date<reportperiod) early,countif(lastupdated>date) later_update,countif(lastupdated=date) same_day,0 as independently_verified_arrivals from fundamentals group by all""",'lastupdated is not the first arrival time')
        if 'market' in which or 'price-replay' in which:
            r=Path('因子研究与量化选股/研究数据/纳斯达克免费数据获取_2026-11-30/derived')
            cal=(r/'XNAS_alias_schedule_1971_2026.csv.gz').resolve()
            check(sha(cal)==read(r/'calendar_provenance.json')['sha256'],'calendar drift')
            q(f"""create temp table sessions as select session_date as day,row_number() over(order by session_date) as seq from read_csv('{cal}',all_varchar=true)""")
            for t in ['stocks','funds']:
                if 'market' in which:report('Q05_'+t,f"""with series as (select ticker,count(*) n,countif(seq is null) off_calendar,max(seq)-min(seq)+1-count(seq) as gaps from {t} left join sessions on date=day group by ticker)
                select sum(n) total,sum(off_calendar) non_calendar,countif(gaps>0) symbols_with_gaps,sum(gaps) possible_gaps from series""",'XNYS calendar alias only, gaps may be suspensions or identity changes',{str(cal):sha(cal)})
                sql=f"""with splits as (select date,ticker,max(value::double) ratio from actions where action='split' group by all),
                series as (select ticker,date,close::double px,closeunadj::double raw,ratio from {t} left join splits using(ticker,date)),
                shifts as (select *,lag(px) over w prior_px,lag(raw) over w prior_raw from series window w as (partition by ticker order by date))
                select ticker,date,ratio,px,raw,prior_px,prior_raw,prior_raw/prior_px*px/raw implied from shifts where ratio is not null or abs(prior_raw/prior_px*px/raw-1)>0.02"""
                dest=Q/(t+'_split_replay.parquet')
                tmp=dest.with_suffix('.partial')
                q(f"copy ({sql}) to '{tmp}' (format parquet)")
                tmp.replace(dest)
                report('Q08_replay_'+t,f"""select count(*) candidates,countif(ratio is null) no_same_day_event,countif(implied is null) missing_prior,countif(abs(implied/ratio-1)<=0.02) within_screen,countif(abs(implied/ratio-1)>0.02) investigate from '{dest}'""",'2 percent screen of change in raw-to-split ratio, not acceptance. Excludes ADR ratio events. Supersedes old price screen. See Q08_distributions for event coverage',dict(query=sql,sha256=sha(dest)))
        if 'daily' in which:
            report('Q15',"""with f as (select ticker,date,dimension,try_cast(marketcap as double) mc,try_cast(sharesbas as double)*try_cast(price as double)*try_cast(sharefactor as double) reconstructed from fundamentals where dimension in ('ARQ','ARY'))
            select dimension,count(*) n,count(d.ticker) same_date,countif(abs(f.mc-try_cast(d.marketcap as double)*1000000)<=50000) same_mc,countif(abs(reconstructed-try_cast(d.marketcap as double)*1000000)<=50000) within_display_precision from f left join daily d using(ticker,date) group by all""",'same-date AR observations only, not a full daily reconstruction')
        if 'holdings' in which:
            for dimension,summary,suffix in [('ticker','holdings_ticker','holders'),('investorid','holdings_investor','holdings')]:
                keys=['shr','put','cll','fnd','und','wnt','dbt','prf']
                aggs=[]
                for k in keys:
                    pred=f"securitytype='{k.upper()}'"
                    aggs.extend([(k+suffix,f"countif({pred})"),(k+'value',f"sum(if({pred},try_cast(value as decimal(38,4)),0))"),(k+'units',f"sum(if({pred},try_cast(units as decimal(38,4)),0))")])
                aggs.append(('totalvalue','sum(try_cast(value as decimal(38,4)))'))
                sql=f"with a as (select {dimension},date,"+','.join(expr+' as '+col for col,expr in aggs)+f" from holdings group by {dimension},date) select count(*) n,countif(a.date is null) summary_only,countif(b.date is null) detail_only,"+','.join(f"countif(a.{col} is distinct from try_cast(b.{col} as decimal(38,4))) as diff_{col}" for col,_ in aggs)+f" from a full join {summary} b using({dimension},date)"
                expr=[]
                for col,_ in aggs:
                    if not col.endswith(('units','value')):continue
                    size="a.detail_count" if col=="totalvalue" else "a."+col[:3]+suffix
                    expr.append(f"countif(abs(a.{col}-try_cast(b.{col} as decimal(38,4)))>0.05*({size}+1)) outside_{col}")
                sql=sql.replace("with a as (select ","with a as (select count(*) detail_count,").replace(" from a full join ",","+','.join(expr)+" from a full join ")
                report('Q16_'+dimension,sql,'13F detail vs summary consistency only, SEC accession and units still require independent evidence')
if __name__=='__main__':
    guard()
    with external_output_lock(M/'跨表.lock'):run(sys.argv[1:])
