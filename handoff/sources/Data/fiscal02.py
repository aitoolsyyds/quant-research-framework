"""One filing branch for the monthly observation. Preserve every historical reference and competing accession."""
from source02 import *
from collections import Counter,defaultdict
from datetime import date
FY=ADM/'quality-v2.1-r1/原始财报申报版本覆盖/c746480de9bfb118'
SEC=CENTRE/'01_原始数据源/SEC'
def fiscal(db,src,y,tables,day,times,inside,records):
    require(day=='2020-10-30','one observation only')
    gp=key(src,y,'/长线逐键.parquet')
    inputs=key(src,y,'/JKP153%3Agp_at/',day[:7]+'.parquet')
    refs=key(src,y,'/原报时间引用.parquet')
    table(db,'gp',gp,'security_id sid,route,ids,phase,receipts_ok,all_indexed,timing_review,amount_review,released,cutoff',
          'where d=?',[day])
    table(db,'ff',inputs,'security_id sid,route,formula_version,modeled_ratio,annual_ordinals,quarter_ordinals,cutoff_utc',
          'where observation_date=?',[day])
    table(db,'cc',getfile(src,tables,'tickers'),'ticker,permaticker,currency',
          '''where "table"='fundamentals' and permaticker in (select permaticker from master)''')
    gp_rows=strict(db.execute('''select g.sid,g.route,g.ids,g.phase,g.receipts_ok,g.all_indexed,g.timing_review,g.amount_review,
         g.released,g.cutoff,f.route,f.formula_version,f.modeled_ratio,
         if(g.route='ARY',f.annual_ordinals,f.quarter_ordinals),f.cutoff_utc,cc.currency
         from gp g left join ff f using(sid) join master m using(sid)
         left join cc on cc.ticker=m.ticker and cc.permaticker=m.permaticker''').fetchall(),inside)
    db.execute('create or replace temp table required_fy as select sid,route,unnest(ids) idx from gp')
    expected=db.execute('select count(*),count(distinct(sid,route,idx)) from required_fy').fetchone()
    require(expected[0]==expected[1],'repeated filing input')
    db.execute('''create or replace temp table fy as select q.*,f.ticker prior_ticker, f.cik, f.reportperiod,
        f.filed,f.lastupdated prior_updated,f.multiple_versions,f.accession,f.form,f.amended,f.clock_conflict,f.received_from,
        f.public_at,f.vendor_at,f.eligible,f.availability_quality,m.ticker,m.cik cik_hint
        from required_fy q join read_parquet(?) f on q.sid=f.security_id and q.route=f.dimension and q.idx=f.idx
        left join master m using(sid)''',[str(refs)])
    require(db.execute("select count(distinct(sid,route,idx)) from fy").fetchone()[0]==expected[0],'absent references')
    require(db.execute("""select count(*) from fy where filed is null or filed not between '2018-01-01' and ? or reportperiod>filed or
                     received_from > ? or public_at is not null or vendor_at is not null or eligible""",[day,et(times['cutoff'])]).fetchone()[0]==0,'version clock review')
    years=[2018,2019,2020]
    proof=src.read(FY/'汇总.json','99261f802902b8cac8710d6a26151fad6c480ffa0733041ebd3b45e0206b0a3a')
    paths=[str(src.pin(FY/(str(k)+'.parquet'),proof['parts'][str(k)]['file'])) for k in years]
    table(db,'links',paths,'security_id sid,dimension,ticker,date,reportperiod,acc,link_state,original_form,clock_risk,versions,eligible',
        "where dimension in ('ARY','ARQ') and date<=? and security_id in (select sid from gp)",[day])
    sources=[getfile(src,tables,'fundamentals',x) for x in years]
    table(db,'fund',sources,'ticker,dimension,date,reportperiod,lastupdated,try_cast(assets as double) assets,try_cast(gp as double) gp',
        "where dimension in ('ARQ','ARY') and date<=? and ticker in (select ticker from master)",[day])
    joined=db.execute("""select f.sid,f.idx,f.route,f.prior_ticker=f.ticker unchanged_hint,
        try_cast(f.cik as bigint)=try_cast(f.cik_hint as bigint) issuer_equal, f.cik, f.reportperiod, f.filed, f.accession, f.form,
        f.multiple_versions,f.amended,f.clock_conflict,f.received_from,f.availability_quality,
        l.ticker=f.ticker and l.sid=f.sid master_link,l.acc is not distinct from f.accession same_reference,
        l.link_state,l.original_form,l.versions>1 revision_chain,l.eligible, n.ticker is not null joined_snapshot,
        n.lastupdated=f.prior_updated same_timestamp,n.lastupdated>? late_mark,
        isfinite(n.gp) gp_ok,isfinite(n.assets) and n.assets>0 assets_ok
        from fy f left join links l on f.sid=l.sid and f.route=l.dimension and f.reportperiod=l.reportperiod and f.filed=l.date
        left join fund n on n.ticker=f.ticker and n.date=f.filed and n.reportperiod=f.reportperiod and n.dimension=f.route
        order by f.sid, f.idx, f.accession""",[day]).fetchall()
    require(len(joined)==db.execute('select count(*) from fy').fetchone()[0],'join fanned out')
    tracking=defaultdict(lambda:defaultdict(list))
    routes=Counter()
    per=Counter()
    totals=Counter()
    for row in joined:
        (sid,idx,route,unchanged,issuer,cik,report,filing,acc,form,multi,amended,conflict,accepted,grade,linked,
         same_ref,state,original,chain,eligible,exists,stamp,late,gp_ok,assets_ok)=row
        require(sid in inside and route==gp_rows[sid][0] and not eligible,'foreign reference')
        if acc:
            require(accepted is not None and grade=='D' and accepted<=et(times['cutoff']),'new clock evidence')
        markers=dict(ticker_hint_changed=not unchanged,cik_unresolved=not issuer,requires_multiple_versions=bool(multi),
             amended=bool(amended),clock_conflict=bool(conflict),missing_acceptance=accepted is None,issuer_link_unverified=not linked,
             reference_changed=not same_ref,version_chain=bool(chain),missing_snapshot=not exists,
             different_lastupdated=not stamp,updated_after_cutoff=bool(late),missing_gp=not gp_ok,assets_not_positive=not assets_ok)
        data=dict(fiscal_end=report,filed=filing,regulator_acceptance=accepted.isoformat() if accepted else None,
            filing_form=form,reference_digest=sha(encode([sid,route,idx,cik,acc,form])),issues=[k for k,v in markers.items() if v])
        tracking[sid][idx].append(data)
    formulas=set()
    for sid,values in gp_rows.items():
        route,ids,phase,receipt,indexed,timing,amount,released,cut,froute,formula,modeled,ordinal,fcut,currency=values
        require(route==froute and formula and ids==ordinal and cut==et(fcut)==et(times['cutoff']) and not released,'frozen filing linkage')
        require(set(ids)==set(tracking[sid]) and len(ids)<=(1 if route=='ARY' else 4),'fiscal denominator')
        formulas.add(formula)
        routes[route]+=1
        parts=[]
        alerts=Counter()
        for idx in ids:
            alternatives=tracking[sid][idx]
            alerts['ambiguous_accession']+=int(len(alternatives)>1)
            markers=set(t for x in alternatives for t in x['issues'])
            for marker in markers:alerts[marker]+=1
            parts.append(dict(input_key=sha(encode([sid,route,idx])),references=alternatives))
        totals.update(alerts)
        status=dict(currency=currency if currency in ('USD','CAD') else None,route=route,expected_inputs=1 if route=='ARY' else 4,
              recorded_inputs=len(ids),source_phase=phase,original_time_review=timing,amount_review=amount,filing_parts=parts,
              security_first_received_at=None,public_at=None,vendor_at=None,known_at=None,accepted_for_ranking=False)
        records[sha(sid.encode())]['financial']=status
        for name,value in [('received_indicator',receipt),('all_indexed_indicator',indexed),('numeric',modeled is not None),
               ('no_inputs',not ids),('right_part_count',len(ids)==status['expected_inputs']),('ambiguous_accession',alerts['ambiguous_accession']>0),
               ('currency_usd',currency=='USD'),('currency_cad',currency=='CAD'),('currency_unknown',not currency),
               ('changed_ticker',alerts['ticker_hint_changed']>0),('complete_annual_amounts',route=='ARY' and len(ids)==1 and not alerts['missing_gp'] and not alerts['assets_not_positive'])]:
            per[name]+=int(bool(value))
    return dict(ledger='one row per required filing part, all possible SEC accessions retained',routes=dict(routes),
            formula=one(formulas),reference_keys=expected[0],candidate_rows=len(joined),part_issues=dict(totals),
            security_counts=dict(per),public_time_proof=0,source_receipt_proof=0,scope='development only, filing acceptance is not a publication timestamp')
