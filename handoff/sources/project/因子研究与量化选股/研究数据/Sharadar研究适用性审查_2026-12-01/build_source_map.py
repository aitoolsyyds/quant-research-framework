"""Read-only native-ID/event audit. Source download tree and credentials untouched."""
import csv,hashlib,io,json,re,zipfile
from collections import Counter,defaultdict
from datetime import datetime,timedelta,timezone
from pathlib import Path
ROOT=Path(__file__).resolve().parent
SRC=ROOT.parent/'Sharadar全历史_2026-12-01'

def table(name):
    with zipfile.ZipFile(SRC/'raw'/(name+'.zip')) as z:
        with z.open(name+'.csv') as f:yield from csv.DictReader(io.TextIOWrapper(f,encoding='utf-8-sig'))

def dump(name,obj):
    (ROOT/'derived'/name).write_text(json.dumps(obj,ensure_ascii=False,indent=2)+'\n')

def csvout(name,rs):
    if not rs:return
    with (ROOT/'derived'/name).open('w',newline='') as f:
        w=csv.DictWriter(f,fieldnames=list(rs[0]));w.writeheader();w.writerows(rs)

def main():
    receipts=[]
    for name in ['descriptions','tickers','actions','events','fundamentals','stocks']:
        p=SRC/'raw'/(name+'.zip');r=json.loads((SRC/'evidence'/(name+'.json')).read_text())
        assert r['status']=='DOWNLOADED' and p.stat().st_size==r['bytes']
        receipt={k:r[k] for k in ['table','status','bytes','sha256','completed_at']}
        receipt['path']=str(p.resolve());receipt['binding']='Downloader receipt;small identity/action/doc ZIPs also hash/CRC checked here'
        if name in ['descriptions','tickers','actions']:
            assert hashlib.sha256(p.read_bytes()).hexdigest()==r['sha256']
            with zipfile.ZipFile(p) as z:assert z.testzip() is None
        receipts.append(receipt)
    dump('source_receipts_snapshot.json',dict(snapshot_at_utc=datetime.now(timezone.utc).isoformat(),sources=receipts))
    desc=list(table('descriptions'));dump('official_field_descriptions.json',desc)
    master=list(table('tickers'));stocks=[r for r in master if r['table']=='stocks'];fund=[r for r in master if r['table']=='fundamentals']
    key_counts=Counter((r['table'],r['ticker']) for r in master)
    perm_counts=Counter((r['table'],r['permaticker']) for r in master)
    assert all(n==1 for n in key_counts.values()),'ambiguous table+ticker'
    assert all(n==1 for n in perm_counts.values()),'ambiguous table+permaticker'
    bysymbol={r['ticker']:r for r in stocks};byfund={r['ticker']:r for r in fund}
    security=[]
    for r in stocks:
        cik=re.search(r'[?&]CIK=(\d+)',r['secfilings'],re.I)
        security.append(dict(r,security_id='SHARADAR:'+r['permaticker'],
             current_company_cik_candidate=cik.group(1).zfill(10) if cik else '',
             category_scope='Issuer/filing category is not sufficient to identify every ADR versus foreign direct ordinary share',
             REIT_status_current='SIC6798_CANDIDATE' if r['siccode']=='6798' else 'NOT_A_COMPLETE_REIT_CLEARANCE',
             historical_exchange_status='USE_EXCHANGE_EVENTS_NOT_CURRENT_FIELD_BACKFILL',
             first_price_is_listing_date=False))
    csvout('security_master_native.csv',security)
    actions=list(table('actions'));counts=Counter(r['action'] for r in actions)
    byaction=defaultdict(list);pairs=defaultdict(lambda:defaultdict(list))
    for r in actions:
        byaction[r['ticker']].append(r)
        if r['action'] in ['exchangefrom','exchangeto','tickerchangefrom','tickerchangeto','sicchangefrom','sicchangeto']:
            pairs[(r['ticker'],r['date'])][r['action']].append(r)
    pair_rows=[];pair_issues=[];exchange_events=defaultdict(list);ticker_events=defaultdict(list);sic_events=defaultdict(list)
    for (ticker,day),ps in sorted(pairs.items()):
        for left,right,target in [('exchangefrom','exchangeto',exchange_events),('tickerchangefrom','tickerchangeto',ticker_events),('sicchangefrom','sicchangeto',sic_events)]:
            if left not in ps and right not in ps:continue
            valid=len(ps[left])==1 and len(ps[right])==1
            field='value' if left=='sicchangefrom' else ('contraticker' if left=='tickerchangefrom' else 'contraname')
            row=dict(ticker=ticker,date=day,event_family=left.replace('from',''),pair_valid=valid,
                     from_value=ps[left][0][field] if len(ps[left])==1 else '',
                     to_value=ps[right][0][field] if len(ps[right])==1 else '',
                     from_label=ps[left][0]['contraname'] if len(ps[left])==1 else '',
                     to_label=ps[right][0]['contraname'] if len(ps[right])==1 else '',
                     from_count=len(ps[left]),to_count=len(ps[right]))
            pair_rows.append(row)
            if valid:target[ticker].append(row)
            else:pair_issues.append(row)
    csvout('paired_historical_events.csv',pair_rows);dump('historical_event_pair_issues.json',pair_issues)
    # Explicit events give half-open boundaries. Source says exchange dates may be
    # effective or reviewed estimates; retain that limitation on every interval.
    intervals=[];chain_issues=[]
    def end_before(day):return (datetime.fromisoformat(day)-timedelta(days=1)).date().isoformat()
    for r in stocks:
        ticker=r['ticker'];evs=sorted(exchange_events.get(ticker,[]),key=lambda x:x['date'])
        listing=[x['date'] for x in byaction[ticker] if x['action']=='listed']
        initiated=[x['date'] for x in byaction[ticker] if x['action']=='initiated']
        start=min(listing) if listing else None
        left_basis='LISTED_EVENT' if start else 'LEFT_CENSORED_COVERAGE_NO_LISTED_EVENT'
        # Finite analysis storage bounds are not invented IPO/listing dates.
        anchor=start or r['firstpricedate'] or '1997-12-31'
        cursor=anchor;venue=evs[0]['from_value'] if evs else r['exchange']
        for ev in evs:
            if ev['from_value']!=venue:
                chain_issues.append(dict(ticker=ticker,date=ev['date'],expected_from=venue,actual_from=ev['from_value']))
            if ev['date']>cursor:
                intervals.append(dict(security_id='SHARADAR:'+r['permaticker'],ticker=ticker,start_date=cursor,end_date_inclusive=end_before(ev['date']),
                     exchange=venue,left_boundary_basis=left_basis,transition_source='actions exchangefrom/exchangeto',
                     date_precision='SOURCE_EFFECTIVE_OR_REVIEWED_ESTIMATE_NOT_DISTINGUISHED_PER_ROW',
                     reconstruction_assumption='Vendor event history treated as complete within coverage;exceptions isolated;not current-exchange backfill'))
            venue=ev['to_value'];cursor=max(cursor,ev['date']);left_basis='EXCHANGE_EVENT'
        intervals.append(dict(security_id='SHARADAR:'+r['permaticker'],ticker=ticker,start_date=cursor,end_date_inclusive='',
             exchange=venue,left_boundary_basis=left_basis,transition_source='actions exchange events;last-listed metadata used only when no event',
             date_precision='SOURCE_EFFECTIVE_OR_REVIEWED_ESTIMATE_NOT_DISTINGUISHED_PER_ROW',
             reconstruction_assumption='Open venue interval is not a statement security survives forever;listing/trading ends handled separately'))
    csvout('exchange_intervals_vendor_reconstruction.csv',intervals);dump('exchange_chain_issues.json',chain_issues)
    # Map only independently unique cross-table legacy aliases. Do not use
    # relatedtickers alone (it includes distinct classes/units),or merge unit
    # separation history into the common class.
    stock_perms={r['permaticker']:r for r in stocks}
    alias_candidates=defaultdict(set)
    for r in master:
        if r['permaticker'] in stock_perms:alias_candidates[r['ticker']].add(r['permaticker'])
    alias_rows=[]
    for alias,ids in sorted(alias_candidates.items()):
        if alias in bysymbol or len(ids)!=1:continue
        pid=next(iter(ids));canonical=stock_perms[pid]['ticker']
        ev=[r for r in ticker_events.get(canonical,[]) if r['from_value']==alias or r['to_value']==alias]
        if ev:
            alias_rows.append(dict(raw_alias=alias,canonical_ticker=canonical,permaticker=pid,
              evidence='Unique same-permaticker row in another metadata table plus paired dated ticker action;not relatedtickers string alone',
              ticker_event_dates=';'.join(r['date'] for r in ev)))
    csvout('cross_table_verified_price_aliases.csv',alias_rows)
    # Historical SIC code intervals,not SIC industry-name strings.
    sic_intervals=[];sic_issues=[]
    for r in stocks:
        evs=sorted(sic_events.get(r['ticker'],[]),key=lambda x:x['date'])
        current=evs[0]['from_value'] if evs else r['siccode'];cursor='1900-01-01'
        for ev in evs:
            if ev['from_value']!=current:sic_issues.append(dict(ticker=r['ticker'],date=ev['date'],expected=current,actual=ev['from_value']))
            if ev['date']>cursor:sic_intervals.append(dict(ticker=r['ticker'],permaticker=r['permaticker'],start_date=cursor,end_date_exclusive=ev['date'],sic_code=current,
                REIT_policy='SIC6798_PROXY_ONLY_NOT_COMPREHENSIVE_LEGAL_REIT_CLASSIFICATION',assumption='Vendor SIC-change history complete within coverage'))
            current=ev['to_value'];cursor=max(cursor,ev['date'])
        sic_intervals.append(dict(ticker=r['ticker'],permaticker=r['permaticker'],start_date=cursor,end_date_exclusive='',sic_code=current,
                REIT_policy='SIC6798_PROXY_ONLY_NOT_COMPREHENSIVE_LEGAL_REIT_CLASSIFICATION',assumption='Current SIC backcast only under explicit no-omitted-change assumption when no events'))
    csvout('sic_intervals_vendor_reconstruction.csv',sic_intervals);dump('sic_chain_issues.json',sic_issues)
    # Listing/exit boundaries are separate from venue segments. Source delisted
    # dates are last-trade dates;do not relabel them legalForm25 effective dates.
    life=[]
    for r in stocks:
        a=byaction[r['ticker']];listed=sorted({x['date'] for x in a if x['action']=='listed'});initiated=sorted({x['date'] for x in a if x['action']=='initiated'})
        exits=sorted({x['date'] for x in a if x['action']=='delisted'})
        units=[x for x in a if x['action']=='spacunitseparation']
        life.append(dict(ticker=r['ticker'],permaticker=r['permaticker'],listed_dates=';'.join(listed),initiated_dates=';'.join(initiated),
             last_trade_exit_dates=';'.join(exits),first_price_date=r['firstpricedate'],last_price_date=r['lastpricedate'],isdelisted_current=r['isdelisted'],
             common_unit_separation_dates=';'.join(sorted({x['date'] for x in units})),prior_unit_tickers=';'.join(sorted({x['contraticker'] for x in units})),
             start_evidence='EXPLICIT_LISTED' if listed else ('ALREADY_LISTED_COVERAGE_INITIATION' if initiated else 'WAIT_NO_LISTED_OR_INITIATED_EVENT'),
             source_exit_semantics='last trade day inclusive;not legal delisting effective time'))
    csvout('listing_life_boundaries.csv',life)
    cases={}
    symbols=['AAPL','MSFT','ACET','ACETQ','ACT','GOOG','GOOGL','ATVI','BBBYQ','LQDA','CERT','AVBP','AEP','PLTR','NVMI','ASML','CELG','ABMD','XLNX','ALXN','CTXS','SPLK']
    for ticker in symbols:
        cases[ticker]=dict(metadata=[r for r in master if r['ticker']==ticker and r['table'] in ['stocks','fundamentals']],
              actions=byaction.get(ticker,[]),exchange_intervals=[r for r in intervals if r['ticker']==ticker])
    dump('representative_identity_action_cases.json',cases)
    relations=[r for r in actions if r['action']=='relation']
    csvout('issuer_relation_edges.csv',relations)
    summary=dict(ticker_rows=len(master),rows_by_table=dict(Counter(r['table'] for r in master)),
        stock_security_rows=len(stocks),fundamental_security_rows=len(fund),
        unique_stock_permatickers=len({r['permaticker'] for r in stocks}),stock_categories=dict(Counter(r['category'] for r in stocks)),
        metadata_table_ticker_duplicate_keys=sum(n-1 for n in key_counts.values()),metadata_table_permaticker_duplicate_keys=sum(n-1 for n in perm_counts.values()),
        action_rows=len(actions),action_type_counts=dict(counts),paired_event_rows=len(pair_rows),pair_issues=len(pair_issues),exchange_chain_issues=len(chain_issues),
        exchange_interval_rows=len(intervals),sic_interval_rows=len(sic_intervals),sic_chain_issues=len(sic_issues),verified_legacy_price_aliases=len(alias_rows),
        foreign_ADR_issuer_category_is_not_certificate_type=True,
        terms_status='NO_SEPARATE_LICENSE_TERMS_FILE_PRESENT_IN_INITIAL_SOURCE_DIRECTORY;download owner supplies terms;no independent upload',
        no_API_key_read_or_API_download=True)
    dump('source_identity_action_summary.json',summary)
    print(json.dumps({k:v for k,v in summary.items() if k not in ['action_type_counts','stock_categories']},ensure_ascii=False,indent=2))

if __name__=='__main__':main()
