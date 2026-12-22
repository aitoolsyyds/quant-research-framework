"""Recheck historical ROC arithmetic and attach price evidence. No future outcomes."""
from diagnostic_v31 import PRIOR, PINS, run, check, pin, read
from research_gp_clock import CAL
from research_quote_windows_check import REPORT as AUDIT, LEDGER
from coverage_v31 import INDEX,ROC,NATR
from pathlib import Path
from research_usage_coverage import REPORT as MISSING

PINS.update({MISSING:'be6105cb34578c7b4c331c134ae684c05fb201da270c043b2a74a5c8d227657f',
    AUDIT:'3a5c6bbdda6b184bddca8138c967fdd35affa8d5b6e1c205b834967311d7170f',
    LEDGER:'dc6800f2d1e24bbbee61c48ccc048fe2d78ab1fc9a4817a52ab06509fdf3322f',
    INDEX:'880a08a88dde072d0f83ace3abf487b47a30a3819060a30309f02fdec4e73cc7',
    CAL:'da2ef1d5961a59f1e42581b83c45fa574de93f42a40255010300a7784040be14'})


def prepare(db):
    q=db.execute
    ledger=read(LEDGER)
    check(read(AUDIT)['source'][str(LEDGER)]==PINS[LEDGER] and not ledger['eligible'],'binding')
    q("""create temp table sessions as select session_date d,lag(session_date,10) over seq lagged,
        lead(session_date) over seq stamp,lead("close"::timestamptz) over seq as decision
        from read_csv(?,all_varchar=true) window seq as (order by session_date)""",[str(CAL)])
    q("""create temp table periods(d varchar,formula varchar,n integer,roc integer,natr integer,
        complete_risk integer,clean_reference integer,moderate integer,large integer,
        no_reference integer,identity_alert integer,empty_volume integer,changed integer,
        venue_alert integer,no_exception integer,max_delta double)""")
    p=MISSING.parent/'旧缺口.parquet'
    pin(p,read(MISSING)['files'][p.name])
    q("""create temp table previous_gaps as select id,d,dt,ticker,issue from read_parquet(?)
         where purpose='ROC10' and has_now and not eligible""",[str(p)])
    q("""create temp table mismatch(id bigint,d varchar,dt varchar)""")
    for year,h in sorted(ledger['parts'].items()):
        p=LEDGER.parent/year/'核对.json'
        pin(p,h)
        part=read(p)
        check(part['binding']==ledger['binding'] and not part['eligible'],'annual')
        f=p.parent/'观察风险.parquet'
        pin(f,part['files'][f.name])
        files={ROC:[],NATR:[]}
        for name,path,digest in q("""select source,result,result_sha256 from read_parquet(?)
             where source in (?,?) and left(month,4)=?""",[str(INDEX),ROC,NATR,year]).fetchall():
            files[name].append(pin(Path(path),digest))
        check(len(files[ROC])==len(files[NATR])==12,year)
        q("""create or replace temp table checked as with
            prices as (select * from read_parquet(?) where not monthly),
            rocs as (select security_id,observation_date as d,cutoff_utc,lag_day,lag_close,current_close,
                 lag_source_row_id,current_source_row_id,modeled_roc_pct as v,numerical_status,
                 release_state,source_id,formula_version,strict_known_at_proven,qualification_asof_model
                 from read_parquet(?)),
            risks as (select security_id,observation_date as d,cutoff_utc,formula_version as seed,
                 source_id as risk_source,release_state as risk_state,modeled_natr_pct as risk_value
                 from read_parquet(?))
            select *,abs(v-100.0*(current_close-lag_close)/lag_close) as delta
            from rocs full join risks using(security_id,d,cutoff_utc)
            full join prices on security_id='SHARADAR:'||prices.id and rocs.d=prices.d
             and rocs.cutoff_utc=prices.cutoff_utc
            left join sessions on sessions.d=rocs.d""",[str(f),files[ROC],files[NATR]])
        count,unique,bad=q("""select count(*),count(distinct (security_id,d)),countif(
          id is null or source_id is distinct from ? or risk_source is distinct from ?
          or eligible is distinct from false or strict_known_at_proven is distinct from false
          or release_state is distinct from 'HELD_CLOCK' or risk_state is distinct from 'HELD_CLOCK'
          or formula_version is distinct from 'MOM_ROC_direct_endpoint_real.1' or seed is null
          or left(d,4)<>? or stamp is null or lagged is null or decision is null
          or lag_day is distinct from lagged or asof_day is distinct from stamp
          or qualification_asof_model::timestamptz is distinct from decision
          or cutoff_utc::timestamptz is distinct from decision+interval '1 second'
          or (lag_close is null)<>(lag_source_row_id is null) or (current_close is null)<>(current_source_row_id is null)
          or (v is null)<>(current_close is null or lag_close is null)
          or (v is not null and a_state is distinct from 'PRESENT')
          or (v is null and a_state='PRESENT' and a_change is distinct from 2) or (risk_value is not null)<>(b_state='PRESENT')
          or numerical_status is distinct from if(v is null,'MISSING_REQUIRED_ENDPOINT','VALID')
          or (v is not null and (lag_close<=0 or current_close<=0 or not isfinite(delta)
          or delta>1e-10+1e-12*abs(v))) or risk_value<0 or (risk_value is not null and not isfinite(risk_value)))
          from checked""",[ROC,NATR,year]).fetchone()
        check(count==unique and bad==0,(year,count,unique,bad))
        q("""insert into mismatch select id,d,lag_day from checked
          where v is null and a_state='PRESENT' and lag_close is null union all
          select id,d,d from checked where v is null and a_state='PRESENT' and current_close is null""")
        q("""insert into periods select d,seed,count(*),count(v),count(risk_value),
           countif(v is not null and risk_value is not null),
           countif(v is not null and (a_risk&31)=0),countif(v is not null and (a_risk&31)=8),
           countif(v is not null and (a_risk&16)>0),countif(v is not null and (a_risk&6)>0),
           countif(v is not null and (a_risk&640)>0),countif(v is not null and (a_risk&96)>0),
           countif(v is not null and a_change<>0),countif(v is not null and issue is not null),
           countif(v is not null and a_risk=0 and a_change=0 and issue is null),max(delta)
           from checked group by 1,2""")
    check(q("select count(*),count(distinct d),sum(n),sum(roc),sum(natr),sum(complete_risk) from periods").fetchone()
          ==(2766,2766,7265747,7246221,5195802,5195802),'coverage')
    for a,b in [('previous_gaps','mismatch'),('mismatch','previous_gaps')]:
        check(not q(f'select id,d,dt from {a} except all select id,d,dt from {b} limit 1').fetchall(),'unexplained endpoint drift')
    check(q("select count(*),count(distinct(id,d)),count(distinct id) from mismatch").fetchone()==(1561,781,3),'recheck revised gaps')
    prev=read(PRIOR)['coverage']
    for d,seed,n,r,b in q("select d,formula,n,roc,natr from periods").fetchall():
        check(prev[ROC]['dates'][d][:2]==[r,n] and prev[NATR]['dates'][d][:2]==[b,n]
              and prev[NATR]['dates'][d][-1]==seed,'daily')
    results=q("""select sum(n),sum(roc),sum(roc-complete_risk) incomplete_risk,
       sum(clean_reference),sum(moderate),sum(large),sum(no_reference),sum(identity_alert),sum(empty_volume),
       sum(changed),sum(venue_alert),sum(no_exception),max(max_delta)
       from periods""").fetchone()
    return dict(columns=['expected','roc','without_natr','exact_endpoints','non_large_only','large',
        'missing_or_invalid_reference','identity_alert','volume_alert','input_changed','venue_alert',
        'no_listed_exception','max_arithmetic_error'],totals=list(results)),[('逐交易日端点核对','periods','d'),
        ('版本差异只作诊断','previous_gaps','id,d,dt')]


if __name__=='__main__':
    run(__file__,'ROC端点和时钟核对','旧模型时点，仅核对算术与窗口风险。对照缺失、差异与身份等提示可重叠，不能当成错误。未确认严格可用时间，仍为诊断，NATR独立。',prepare)
