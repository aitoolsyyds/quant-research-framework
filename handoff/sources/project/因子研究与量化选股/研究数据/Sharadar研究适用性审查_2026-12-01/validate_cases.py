"""Independent price/action/vintage case checks and supported rights packet."""
import csv,hashlib,json,re,statistics
from datetime import date
from pathlib import Path
import pyarrow.parquet as pq
ROOT=Path(__file__).resolve().parent;DATA=ROOT.parent;BOARD=DATA.parent

def dump(name,obj):(ROOT/'derived'/name).write_text(json.dumps(obj,ensure_ascii=False,indent=2,default=str)+'\n')

def main():
    from build_source_map import table
    prices=pq.read_table(ROOT/'derived/representative_daily_prices.parquet').to_pylist()
    bykey={(r['ticker'],r['date'].isoformat()):r for r in prices}
    comparisons=[];summary={}
    for sym in ['AAPL','MSFT']:
        src=BOARD/'核查/OSAP_High52_2026-11-30'/(sym+'_daily.csv')
        with src.open() as f:ys=list(csv.DictReader(f))
        for r in ys:
            d=r['date'][:10];actual=bykey[(sym,d)]
            for field in ['open','high','low','close']:
                independent=float(r[field]);value=actual[field]
                comparisons.append(dict(ticker=sym,date=d,field=field,sharadar_value=value,independent_yahoo_value=independent,
                  absolute_difference=abs(value-independent),relative_difference=abs(value-independent)/abs(independent),
                  source_basis='Both split-adjusted;vendor cash/spin adjclose not substituted for close',
                  independent_source_path=str(src.resolve()),independent_source_sha256=hashlib.sha256(src.read_bytes()).hexdigest()))
        summary[sym]={}
        for field in ['open','high','low','close']:
            rs=[r for r in comparisons if r['ticker']==sym and r['field']==field]
            summary[sym][field]=dict(rows=len(rs),median_relative_difference=statistics.median(r['relative_difference'] for r in rs),
              max_relative_difference=max(r['relative_difference'] for r in rs),days_above_0_001=sum(r['relative_difference']>.001 for r in rs))
    with (ROOT/'derived/independent_OHLC_date_comparison.csv').open('w',newline='') as f:
        w=csv.DictWriter(f,fieldnames=list(comparisons[0]));w.writeheader();w.writerows(comparisons)
    dump('independent_price_case_summary.json',summary)
    source_actions=list(table('actions'));cash={r['date']:float(r['value']) for r in source_actions if r['ticker']=='AAPL' and r['action']=='dividend'}
    check=[]
    old=DATA/'首对实验数据阻断补证_2026-11-30/derived/AAPL_2019_2020_cash_amount_crosscheck.csv'
    with old.open() as f:
        for r in csv.DictReader(f):
            d=r['vendor_event_date'];expected=float(r['issuer_nominal_cash_USD'])/float(r['official_split_conversion_factor'])
            check.append(dict(ex_date=d,source_split_basis_cash=cash.get(d),issuer_nominal_cash=float(r['issuer_nominal_cash_USD']),
                official_quote_factor=float(r['official_split_conversion_factor']),expected_normalized_cash=expected,
                passed=d in cash and abs(cash[d]-expected)<1e-9,previous_primary_crosscheck_path=str(old.resolve())))
    assert len(check)==8 and all(r['passed'] for r in check)
    dump('AAPL_cash_basis_primary_crosscheck.json',check)
    # Raw-data restatement check against independently verified original filings.
    facts=pq.read_table(ROOT/'derived/representative_fundamental_versions.parquet').to_pylist()
    khc=[r for r in facts if r['ticker']=='KHC' and r['reportperiod']==date(2017,12,30) and r['dimension'] in ['ARY','MRY']]
    assert len(khc)==2
    assert next(r for r in khc if r['dimension']=='ARY')['assets']==120232000000
    assert next(r for r in khc if r['dimension']=='MRY')['assets']==120092000000
    original=DATA/'纳斯达克免费数据获取_2026-11-30/derived/KHC_restatement_verified.json'
    dump('KHC_AR_MR_original_check.json',dict(rows=khc,primary_verified_source=str(original.resolve()),
        primary_verified_source_sha256=hashlib.sha256(original.read_bytes()).hexdigest(),
        verdict='LIMITED_CASE_AR_PRESERVES_ORIGINAL_MR_HAS_REVISED_VALUE_NOT_GLOBAL_VINTAGE_PASS',
        reliability_exception='2019-05-06 nonreliance includes estimates;do not blindly keep old2017 value.Affected period needs original corrected-vintage overlay ormissing until reliable version.'))
    # Native-ID mapping of prior actual completed transactions,not marketcap.
    master={r['ticker']:r for r in table('tickers') if r['table']=='stocks'}
    oldcases=json.loads((DATA/'纳斯达克免费数据获取_2026-11-30/derived/security_conditional_batches.json').read_text())
    rights=[]
    for c in oldcases:
        sym=c['case_id'].replace('completed_merger_','');m=master[sym]
        match=re.search(r'[?&]CIK=(\d+)',m['secfilings'],re.I)
        assert match and int(match.group(1))==int(c['issuer_cik'])
        hs=dict(c['historical_listing_evidence']);hs['source_sha256']=hashlib.sha256(Path(hs['source_path']).read_bytes()).hexdigest()
        vendor_cash=[x for x in source_actions if x['ticker']==sym and x['action']=='acquisitioncash']
        rights.append(dict(ticker=sym,permaticker=m['permaticker'],security_id='SHARADAR:'+m['permaticker'],
          issuer_CIK_match=True,SEC_completed_event_date=c['applicable_period']['event_date'],
          historical_listing_and_event_source=hs,
          consideration_right=c['consideration_right'],exceptions=c['exceptions'],
          vendor_cash_components=vendor_cash,
          vendor_standard_cash_component_missing=bool(c['consideration_right'].get('cash_USD')) and not vendor_cash,
          cash_receipt_timestamp=None,source_action_date_is_not_SEC_completion_date=True,
          purpose_status='RIGHT_COMPONENTS_SUPPORTED_CVR_VALUE_UNRESOLVED' if sym in ['CELG','ABMD'] else 'SUPPORTED_ORIGINAL_RIGHTS_ADAPTER_UNIT_AND_VALUATION_CHECK_REQUIRED'))
    dump('primary_verified_terminal_rights_native_ids.json',rights)
    # Observe real vendor consideration coverage;do not equate relationship /
    # marketcap rows with payouts or repeat a marketing percentage as QA.
    acquisition_keys={(r['ticker'],r['date']) for r in source_actions if r['action']=='acquisitionby'}
    standard_keys={(r['ticker'],r['date']) for r in source_actions if r['action'] in ['acquisitioncash','acquisitionstock']}
    any_keys={(r['ticker'],r['date']) for r in source_actions if r['action'].startswith('acquisition') and r['action'] not in ['acquisitionby','acquisitionof']}
    dump('vendor_acquisition_component_coverage.json',dict(relationship_events=len(acquisition_keys),
      same_date_with_standard_cash_or_stock=len(acquisition_keys&standard_keys),same_date_with_any_term_type=len(acquisition_keys&any_keys),
      missing_same_date_terms=len(acquisition_keys-any_keys),
      interpretation='Exact-key coverage only;terms may be partial,elections,estimates or different date basis. Presence is not complete economic rights acceptance.',
      primary_case_missing_standard_cash=[r['ticker'] for r in rights if r['vendor_standard_cash_component_missing']]))
    # Put all event types in a typed ledger. Unknown/estimate/election/CVR terms
    # remain missing,never become zeros or a terminal-price surrogate.
    dest=ROOT/'derived/actions_native_inputs.parquet';buf=[];writer=None;roles={}
    for r in source_actions:
        m=master.get(r['ticker']);contra=master.get(r['contraticker']);act=r['action']
        if act=='dividend':role='SPLIT_ADJUSTED_CASH_DISTRIBUTION'
        elif act in ['split','adrratiosplit']:role='UNIT_QA_NO_SECOND_QUANTITY_MULTIPLICATION'
        elif act in ['listed','initiated','delisted','exchangefrom','exchangeto','tickerchangefrom','tickerchangeto','sicchangefrom','sicchangeto','relation','spacunitseparation']:role='IDENTITY_OR_MEMBERSHIP_NOT_CASHFLOW'
        elif act in ['acquisitionby','acquisitionof','mergerto','mergerfrom','bankruptcyliquidation','regulatorydelisting','voluntarydelisting']:role='RELATIONSHIP_OR_FINAL_MARKETCAP_NOT_PAYOUT'
        elif 'elect' in act or 'alternative' in act:role='ELECTION_ALTERNATIVE_DO_NOT_ADD_ROUTES'
        elif 'besteffort' in act or 'estimated' in act:role='INCOMPLETE_OR_ESTIMATED_RIGHTS_REVIEW'
        elif act in ['acquisitioncash','acquisitionstock']:role='CONSIDERATION_COMPONENT_UNIT_AND_CVR_REVIEW'
        elif act in ['spinoff','spinoffdividend','spunofffrom']:role='SPINOFF_COMPONENT_DONT_DOUBLE_COUNT_VALUE_AND_SHARES'
        else:role='ADVANCED_SOURCE_TERMS_REVIEW'
        roles[role]=roles.get(role,0)+1
        try:value=float(r['value']) if r['value'] not in ['', 'N/A'] else None
        except ValueError:value=None
        buf.append(dict(r,value_numeric=value,permaticker=int(m['permaticker']) if m else None,
             contra_permaticker=int(contra['permaticker']) if contra else None,economic_role=role,
             source_unit_mode='Fixed-snapshot split-adjusted share units',
             known_additional_rights_exception='UNRESOLVED_CVR' if r['ticker'] in ['CELG','ABMD'] and act.startswith('acquisition') else '',
             missing_contra_is_zero_receipt=False))
        if len(buf)>=32768:
            t=pa.Table.from_pylist(buf)
            if writer is None:writer=pq.ParquetWriter(dest,t.schema,compression='zstd')
            writer.write_table(t);buf=[]
    if buf:writer.write_table(pa.Table.from_pylist(buf))
    writer.close();dump('action_economic_role_counts.json',roles)
    print(json.dumps(dict(independent_price_cells=len(comparisons),AAPL_cash_checks_passed=8,KHC_versions_checked=2,primary_terminal_cases=len(rights),action_rows=len(source_actions)),indent=2))

if __name__=='__main__':
    import pyarrow as pa
    main()
