"""Read-only evidence checks; metadata counts, bounded projections and synthetic boundaries."""
import json
import sys
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
import duckdb
from register import P, qi, qs, sha
from query import select
sys.dont_write_bytecode = True

def main():
    plan = json.loads((P/'registration_plan.json').read_text())
    checks, evidence = [], {}
    def check(name, condition, detail=None):
        checks.append({'name':name,'pass':bool(condition),'detail':detail})
        if not condition:
            raise AssertionError(name)
    def reject(name, call, phrase):
        try:
            call()
        except Exception as e:
            check(name,phrase in str(e),str(e))
        else:
            check(name,False,'Unexpected acceptance')
    # A brand-new connection, read_only=True, after writer was closed.
    with duckdb.connect(str(P/'research.duckdb'),read_only=True) as con:
        con.execute("SET TimeZone='UTC'; SET threads=2; SET memory_limit='1GB'")
        check('readonly_reopen_version',con.execute('SELECT duckdb_version FROM meta.build').fetchone()[0]=='2.0.1')
        reject('readonly_write_rejected',lambda:con.execute('CREATE TABLE forbidden_write(x INT)'), 'read-only')
        counts = {}
        for t,f in plan['raw'].items():
            schema = con.execute('DESCRIBE raw.'+qi(t)).fetchall()
            check('raw_schema_'+t,[(r[0],r[1]) for r in schema]==[(x['name'],'VARCHAR') for x in f['fields']])
            n = con.execute('SELECT sum(row_group_num_rows) FROM parquet_metadata(?) WHERE column_id=0',[f['path']]).fetchone()[0]
            counts[t] = n
            check('footer_count_'+t,n==f['rows'],{'rows':n,'row_groups':f['row_groups']})
        evidence['raw_footer_counts'] = counts
        check('all14_raw_registered',con.execute("SELECT count(*) FROM meta.tables WHERE namespace='raw'").fetchone()[0]==14)
        check('raw_total_metadata_only',sum(counts.values())==204844137)
        raw = select(con,'raw.stocks',['ticker','date','closeunadj'],ticker='AAPL',start='2020-01-02',end='2020-01-03',limit=2)
        typed = select(con,'typed.stocks_mapped',['ticker','date','permaticker','closeunadj','source_row_id','assumed_available_at','verified_published_at'],ticker='AAPL',start='2020-01-02',end='2020-01-03',limit=2)
        evidence['raw_query'] = raw
        evidence['typed_query'] = typed
        check('raw_and_typed_two_real_rows',len(raw['rows'])==len(typed['rows'])==2)
        for i,row in enumerate(typed['rows']):
            check('typed_native_class_'+str(i),row[2]==199059 and row[-1] is None)
            check('assumed_clock_after_observation_'+str(i),row[-2].date()>row[1])
            # Independent raw ordinal lookup, not the same view called twice.
            origin = con.execute('SELECT ticker,date,closeunadj FROM read_parquet(?,file_row_number=true) WHERE file_row_number=?',[plan['raw']['stocks']['path'],row[4]]).fetchone()
            check('raw_source_ordinal_'+str(i),origin[0]==row[0] and origin[1]==str(row[1]) and Decimal(origin[2])==Decimal(str(row[3])),{'source_row_id':row[4],'original':origin})
        for ns in ('raw','typed'):
            x = select(con,ns+'.stocks' if ns=='raw' else 'typed.stocks_mapped',['ticker','date','closeunadj'],ticker='AAPL',start='2020-01-02',end='2020-01-03',limit=2,explain=True)
            text = '\n'.join(r[1] for r in x['rows'])
            (P/(ns+'_projection_filter_explain.txt')).write_text(text)
            check(ns+'_projection_and_filter_pushdown','Projections:' in text and 'Filters:' in text and "ticker='AAPL'" in text.replace(" ","") and 'date>=' in text.replace(" ","") and 'closeunadj' in text and 'PARQUET' in text.upper())
        # Join is narrowly scoped to an exact native class and ticker, not a market-wide join.
        sql = "SELECT s.ticker,s.date,s.permaticker,m.security_id FROM typed.stocks_mapped s JOIN reference.native_security_snapshot m ON s.permaticker=TRY_CAST(m.permaticker AS BIGINT) AND s.ticker=m.ticker WHERE s.ticker='AAPL' AND s.permaticker=199059 AND s.date=DATE '2020-01-02' LIMIT 3"
        joined = con.execute(sql).fetchall()
        evidence['explicit_native_identity_query']={'sql':sql,'rows':joined}
        check('explicit_class_identity_join',len(joined)==1 and joined[0][3]=='SHARADAR:199059')
        total = con.execute("SELECT footer_rows FROM meta.tables WHERE namespace='typed' AND name='stocks_all_source'").fetchone()[0]
        check('no_overlay_fact_append',total==45635360)
        identity = con.execute('SELECT count(*),count(DISTINCT c.source_row_id),count(q.source_row_id) FROM candidate.ordinary_stock_identity c LEFT JOIN typed.stocks_quarantine q USING(source_row_id)').fetchone()
        check('candidate_overlay_only_existing_quarantine',identity==(1234,1234,1234),identity)
        pre = con.execute('SELECT count(*),count(q.source_row_id) FROM candidate.preseparation_identity c LEFT JOIN typed.stocks_quarantine q USING(source_row_id)').fetchone()
        check('preseparation_not_new_facts',pre==(55,55),pre)
        check('overlay_preseparation_disjoint',con.execute('SELECT count(*) FROM candidate.ordinary_stock_identity c JOIN candidate.preseparation_identity p USING(source_row_id)').fetchone()[0]==0)
        na = con.execute("SELECT ticker FROM raw.tickers WHERE ticker='NA' LIMIT 3").fetchall()
        evidence['literal_NA_actual'] = na
        check('actual_NA_ticker_preserved',len(na)>0 and all(r[0]=='NA' for r in na))
        check('NA_NULL_distinction_fixture',con.execute("SELECT 'NA' IS NOT NULL, NULL IS NULL").fetchone()==(True,True))
        check('typed_price_units',con.execute("SELECT unit FROM meta.columns WHERE namespace='typed' AND table_name='stocks_mapped' AND name='closeunadj'").fetchone()[0]=='USD/event-date share')
        check('typed_assumed_not_verified',con.execute("SELECT status FROM meta.columns WHERE namespace='typed' AND table_name='stocks_mapped' AND name='available_at'").fetchone()[0]=='ASSUMED_NEXT_SESSION_CLOSE_NOT_VERIFIED')
        reject('pending_cleaned_fundamentals_rejected',lambda:select(con,'cleaned.fundamentals',['ticker']), 'TABLE_NOT_READY')
        reject('unregistered_attempt_rejected',lambda:select(con,'cleaned.attempt_uncommitted',['ticker']), 'UNREGISTERED_TABLE')
        reject('star_cli_rejected',lambda:select(con,'raw.stocks',['*']), 'Explicit unique')
        reject('duplicate_column_rejected',lambda:select(con,'raw.stocks',['ticker','ticker']), 'Explicit unique')
        reject('excess_limit_rejected',lambda:select(con,'raw.stocks',['ticker'],limit=1001), 'limit')
        check('A_cleaned_snapshot_count',con.execute("SELECT count(*) FROM meta.tables WHERE namespace='cleaned' AND status='A_COMMITTED_PHYSICAL_G1_NOT_PIT_ELIGIBILITY'").fetchone()[0]==4)
        for t,e in plan['A']['cleaned'].items():
            actual = {r[0] for r in con.execute("SELECT path FROM meta.files WHERE namespace='cleaned' AND table_name=?",[t]).fetchall()}
            whitelist = {str(Path(plan['A']['production_root'])/p['facts']['path']) for p in e['committed_refs']}
            check('A_exact_committed_whitelist_'+t,actual==whitelist and not any('*' in p for p in actual))
            rows = con.execute('SELECT sum(row_group_num_rows) FROM parquet_metadata(?) WHERE column_id=0',[list(actual)]).fetchone()[0]
            check('A_cleaned_footer_'+t,rows==e['source_rows'])
        reject('wide_normalized_cli_rejected',lambda:select(con,'cleaned.metrics',['price'],limit=1),'UNSUPPORTED_EXACT_SQL_TYPE')
        reject('wide_normalized_native_SQL_rejected',lambda:con.execute('SELECT price FROM cleaned.metrics LIMIT 1').fetchall(),'UNSUPPORTED_EXACT_SQL_TYPE')
        safe = select(con,'cleaned.metrics',['ticker','date','parquet_physical_ordinal','available_at'],limit=3)
        evidence['safe_cleaned_projection'] = safe
        check('safe_cleaned_columns_queryable',len(safe['rows'])==3 and all(r[-1] is None for r in safe['rows']))
        exact = select(con,'exact_source.metrics',['ticker','price','parquet_physical_ordinal'],limit=3)
        evidence['exact_source_strings'] = exact
        check('real_source_exact_strings',len(exact['rows'])==3 and all(isinstance(r[1],str) for r in exact['rows']))
        check('wide_columns_explicitly_marked',con.execute("SELECT count(*) FROM meta.columns WHERE namespace='cleaned' AND status='UNSUPPORTED_EXACT_SQL_TYPE'").fetchone()[0]==sum((f['decimal_precision'] or 0)>38 for e in plan['A']['cleaned'].values() for f in e['parts'][0]['fields']))
        fixture = con.execute('SELECT source_exact FROM read_parquet(?)',[str(P/'decimal76_fixture.parquet')]).fetchall()
        check('synthetic_76_digit_source_string_exact',fixture[1][0]=='1234567890123456789012345678901234567890123456789012345678.123456789012345678')
        check('database_only_small_catalog_tables',set(r[0] for r in con.execute("SELECT table_schema FROM information_schema.tables WHERE table_type='BASE TABLE'").fetchall())=={'meta'})
    result={'status':'PASS_LOCAL_QUERY_PROTOTYPE_WITH_EXPLICIT_LIMITS','version':'local-duckdb-query.1','completed_at_utc':datetime.now(timezone.utc).isoformat(),'check_count':len(checks),'checks':checks,'evidence':evidence,'database_sha256':sha(P/'research.duckdb'),'limitations':['Not all14 cleaned;10 pending at pinned A generation','19 Decimal256 normalized metric columns unsupported exact SQL; fail explicitly','B float64 values remain existing approximate representation','No point-in-time purpose eligibility implied; verified publication unknown','No factors, labels, returns or effects computed']}
    (P/'validation.json').write_text(json.dumps(result,ensure_ascii=False,default=str,indent=2)+'\n')
    print(json.dumps({k:result[k] for k in ('status','check_count','database_sha256')}))
if __name__=='__main__':
    main()
