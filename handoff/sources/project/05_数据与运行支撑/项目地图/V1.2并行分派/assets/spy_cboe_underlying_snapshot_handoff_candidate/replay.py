"""Bind the actual SPY ETF underlying prices in the retained Cboe sample to original gates."""
from collections import Counter
from contextlib import closing
from csv import DictReader
from datetime import datetime, timedelta, timezone
from decimal import Decimal as D
from hashlib import file_digest, sha256
from io import BytesIO, TextIOWrapper
import json
import os
from pathlib import Path
import re
import sqlite3
import subprocess
import sys
from zipfile import ZipFile
from zoneinfo import ZoneInfo

import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
ASSETS = HERE.parent
LANES = ASSETS.parent
PROJECT = next(p for p in HERE.parents if p.name == '量化研究')
ENGINE = PROJECT/'05_数据与运行支撑/Investment_OS_2.0'
RESEARCH = LANES/'research/wave2'
DAY, ID = '2023-08-25', 'SHARADAR:118691'
COLUMNS = ('underlying_bid_1545', 'underlying_ask_1545', 'underlying_bid_eod', 'underlying_ask_eod')

sys.path.insert(0,str(ENGINE))
from domains.data_support import close_batches, managed_open_market as opening
from domains.historical_performance import asset_research
from domains.user_config import etf_research, managed_close


def need(ok, reason):
    if not ok:
        raise ValueError(reason)


def pin(path, expected=None):
    path = path.resolve()
    with path.open('rb') as data:
        digest=file_digest(data,'sha256').hexdigest()
    need(digest in (expected,) or expected is None,'IMMUTABLE_SOURCE_SHA_CHANGED:' + str(path))
    return {'path':str(path),'bytes':path.stat().st_size,'sha256':digest}


def read(path):
    return json.loads(path.read_bytes())


def write(path, body):
    with path.open('x') as target:
        json.dump(body,target,ensure_ascii=False,indent=2,allow_nan=False)
        target.write('\n')
    return pin(path)


def guard(event,args):
    if event.startswith('socket.') or event in {'fcntl.flock','fcntl.lockf'}:
        raise PermissionError('NO_PRODUCTION_LOCK_OR_NETWORK')
    if event == 'sqlite3.connect':
        value=str(args[0]); need(value.endswith('?mode=ro') or Path(value).resolve().is_relative_to(HERE),
                                 'NO_ORIGINAL_SQLITE_WRITES')
    if event == 'open' and not isinstance(args[0],int):
        path=Path(os.fsdecode(args[0])).resolve()
        flags=args[2] & (os.O_CREAT | os.O_WRONLY | os.O_RDWR | os.O_APPEND | os.O_TRUNC)
        need(not flags or path.is_relative_to(HERE),'NO_SHARED_WRITES')


def utc(clock):
    dt=datetime.fromisoformat(f'{DAY}T{clock}').replace(tzinfo=ZoneInfo('America/New_York'))
    return dt.astimezone(timezone.utc).isoformat()


def denied(reason, fn, *args):
    try:
        fn(*args)
    except (ValueError, KeyError) as error:
        observed=getattr(error,'code',str(error))
        need(observed == reason, 'ORIGINAL_CODE_CHANGED:' + str(observed))
        return {'status':'rejected','reason':observed}
    raise AssertionError('UNEXPECTED_ACCEPTANCE:' + reason)


def source_archive():
    prior = read(RESEARCH/'RESULT.json')
    source = RESEARCH/'sources/cboe_eod_sample.download'
    spec = RESEARCH/'sources/cboe_eod_layout.pdf'
    public = prior['source_bindings']['public_sample_attachments']
    source_ref=pin(source,public[str(source.relative_to(PROJECT))]['sha256'])
    spec_ref=pin(spec,public[str(spec.relative_to(PROJECT))]['sha256'])
    option = read(RESEARCH/'run/option_market_sample.json')
    option_file = pin(RESEARCH/'run/option_market_sample.json')
    need(option['instrument']['underlying_instrument_id']==ID and datetime.fromisoformat(option['quote']['quoted_at'])==datetime.fromisoformat(utc('15:45:00')),
         'EXACT_RETAINED_PUBLISHED_UNDERLYING_ID_OR_CLOCK_CHANGED')
    specifications=subprocess.run(['/opt/homebrew/bin/pdftotext','-layout',str(spec),'-'],capture_output=True,
                                  text=True,check=True,timeout=10).stdout
    normalized=' '.join(specifications.split())
    need('largest size from an options exchange participant' in normalized
         and 'last quote for the underlying instrument' in normalized and 'closing time is product dependent' in normalized
         and '15:45 U.S. Eastern' in normalized,'ORIGINAL_STORED_LAYOUT_CHANGED')
    rows_by_member={}
    per_member={}
    with ZipFile(source) as packet:
        readme=packet.read('OptionEOD_Sample_ReadMe.txt')
        need(sha256(readme).hexdigest()==option['input_bindings']['readme_sha256']
             and b'for demonstration purposes only' in readme and b'different representative records' in readme,
             'PUBLIC_DEMONSTRATION_TERMS_CHANGED')
        for member, declared in option['input_bindings']['member_sha256'].items():
            payload=packet.read(member)
            member_sha=sha256(payload).hexdigest()
            need(member_sha==declared,'ORIGINAL_ARCHIVE_MEMBER_HASH_CHANGED')
            with TextIOWrapper(BytesIO(payload),encoding='utf-8-sig',newline='') as rows:
                reader=DictReader(rows)
                selection={}
                for row in reader:
                    if row['underlying_symbol']!='SPY':
                        continue
                    key=tuple(row[k] for k in ('root','expiration','strike','option_type','delivery_code'))
                    need(row['quote_date']==DAY and key not in selection,'EXACT_CBOE_SPY_SERIES_DATE_IDENTITY')
                    selection[key]=row
                headers=reader.fieldnames
            rows_by_member[member]=selection
            qty_fields=[h for h in headers if 'size' in h]
            per_member[member]={'sha256':member_sha,'rows':len(selection),
                 '15_45_underlying_pair_counts': [{'pair':list(k),'rows':c} for k,c in Counter(
                    (r[COLUMNS[0]],r[COLUMNS[1]]) for r in selection.values()).items()],
                 'eod_underlying_pair_counts': [{'pair':list(k),'rows':c} for k,c in Counter(
                    (r[COLUMNS[2]],r[COLUMNS[3]]) for r in selection.values()).items()],
                 'size_columns_options_only':qty_fields,
                 'underlying_share_size_columns':[h for h in qty_fields if 'underlying' in h],
                 'underlying_venue_or_exact_event_time_columns':[h for h in headers if 'venue' in h or h.endswith('timestamp')]}
    first,other=rows_by_member.values()
    need(first.keys()==other.keys() and len(first)==7630,'SEVEN_THOUSAND_SIX_HUNDRED_THIRTY_EXACT_SHARED_SERIES')
    equal=sum(tuple(first[k][c] for c in COLUMNS[:2])==tuple(other[k][c] for c in COLUMNS[:2]) for k in first)
    different=sum(tuple(first[k][c] for c in COLUMNS[2:])!=tuple(other[k][c] for c in COLUMNS[2:]) for k in first)
    example=('SPY','2023-09-15','440.000','C','')
    need(equal==different==7630 and all(x['rows']==7630 and len(x['eod_underlying_pair_counts'])==1
        and not x['underlying_share_size_columns'] and not x['underlying_venue_or_exact_event_time_columns']
        for x in per_member.values()),'TWO_FULL_MEMBER_VARIANTS_OR_FIELDS_DRIFT')
    return {'source_archive':source_ref,'source_layout':spec_ref,'previous_exact_series_receipt':option_file,
            'previous_project_verification':pin(RESEARCH/'RESULT.json'),'known_local_copy_existed_by':prior['verified_at'],
            'exact_historical_project_receipt':None,'source_first_available_at':None,
            'same_archive_not_independent_data_feeds':True,'licence_scope':'Retained Cboe public demonstration only',
            'matched_series_two_members':len(first),'15_45_member_pairs_matching':equal,'eod_member_pairs_differing':different,
            '15_45_snapshot_utc':utc('15:45:00'),'regular_stock_session_open_utc':utc('09:30:00'),
            'regular_stock_session_close_utc':utc('16:00:00'),'last_underlying_eod_quote_exact_time':None,
            'members':per_member,'example_actual_option_size_contracts_not_etf_shares':
            {key:first[example][key] for key in ('bid_size_1545','ask_size_1545','bid_size_eod','ask_size_eod')}}


def original_funds():
    prior=read(RESEARCH/'RESULT.json')
    ref = prior['source_bindings']['sharadar_local_inputs']['normalized_quotes']
    legal=read(ASSETS/'wave5/latest_02/receipt.json')['evidence']['known_vendor_receipts']['funds']
    need(pin(Path(ref['path']),ref['sha256'])==ref,'EXACT_AUTHORIZED_FUNDS_ASSET')
    data=pq.read_table(ref['path'],filters=[('ticker','==','SPY'),('date','==',DAY)],
        columns=['ticker','date','open','closeunadj','volume','lastupdated'],use_threads=False,pre_buffer=False).to_pylist()
    value,=data
    need(value['closeunadj']=='439.97','EXACT_OTHER_STORED_MARK_CHANGED')
    return {'normalized_source':ref,'original_project_archive_receive':legal,'receipt_source':pin(ASSETS/'wave5/latest_02/receipt.json'),
            'stored_daily_input':value,'session_close_label_utc':utc('16:00:00'),
            'valuation_proof': denied('ETF_VALUATION_NOT_RECEIVED',etf_research.marks_at,{ID:value['closeunadj']},utc('16:00:00'),
                                      {ID},{(ID,etf_research.utc(utc('16:00:00'))):{
                                        'observed_at':utc('16:00:00'),'received_at':legal['completed_at'],
                                        'source_version':legal['sha256']}},legal['sha256'])}


def original_market_refusal(archive, identity):
    read_receipt = {'observed_at':archive['15_45_snapshot_utc'],'received_at':None,
                    'source_version':archive['source_archive']['sha256']}
    quotation=denied('ETF_QUOTE_NOT_RECEIVED',etf_research.known,read_receipt,archive['15_45_snapshot_utc'],
                     archive['source_archive']['sha256'],'ETF_QUOTE_NOT_RECEIVED')
    # Exact identity projection of the observed closed-form Cboe row. No venue, share units or capacity is assigned.
    reach={'security_id':ID,'vendor_instrument_id':ID,'listing_mic':identity['listing_mic'],
           'venue_mic':None,'session_date':DAY,'observed_at':archive['15_45_snapshot_utc']}
    lexical=denied('05_OPEN_ROW_ID_DATE_VENUE_OR_UNIT_INVALID',opening.opening_quotes,
                   {'rows':[reach],'declared_rows':1,'session_date':DAY},{},{'instruments':{
                       ID:{'instrument_id':ID,'listing_mic':identity['listing_mic']}}},{ID},utc('09:30:00').replace('+00:00','Z'))
    authority=close_batches.authority()
    need(ID not in set(authority['allowed_instruments'].values()),'LATEST_05_CLOSE_AUTHORITY_SCOPE_CHANGED')
    return {'actual_quote_historical_clock_gate':quotation,'actual_current_05_open_identity_and_venue_gate':lexical,
            'current_05_open_eligible_listing_mics':['XNAS','XNYS'],
            'current_05_open_quantity_unit':opening.QUANTITY_UNIT,'current_05_close_SPY_entitlement':False,
            'historical_ETF_bid_shares':None,'historical_ETF_ask_shares':None,'actual_shares_matched_or_posted':None}


def equity_controls():
    latest=LANES/'selection/current_true_equity_handoff_candidate/mara-hetnwd4v'
    result=read(latest/'RESULT.json')
    ms=result['01']['source_documents'][1]['data']
    mara=pin(PROJECT/ms['path'],ms['sha256'])
    macys=LANES/'research/wave6/replay.json'
    index=read(macys)['result']['final']['issuer_source']
    external=LANES/'research/wave21/public_evidence.json'
    exact_index=read(external)['sec_item_8_01']
    need(index['form']=='8-K' and index['accession']==exact_index['accession']
         and index['accepted_at']==exact_index['accepted_at_utc'], 'EXACT_PRIOR_NYSE_EQUITY_ISSUER_FILING')
    capture=LANES/'research/wave6/captured'
    manifest=read(capture/'manifest.json')
    records={}
    for label in ('nyse_opening_2024-11-25','nyse_opening_2024-12-11','nyse_opening_2026-12-04'):
        receipt=manifest['requests'][label]
        path=capture/receipt['file']
        ref=pin(path,receipt['sha256'])
        rows=read(path)
        records[label]={'source':ref,'http_status':receipt['status'],'rows':len(rows),
                        'symbols_and_mics':sorted({r['symbol']+'/'+r['mic'] for r in rows})}
    need(all(not any(x.startswith('SPY/') for x in row['symbols_and_mics']) for row in records.values()),
         'ORIGINAL_NYSE_OFFER_HAS_NEW_SPY_REVIEW_SOURCE')
    anchor=read(latest/'SAME_ID_AND_TARGET_RECONCILIATION.json')
    return {'mara_XNAS_original_form10qa':mara,'mara_sec_received_at':ms['published_at'],
            'mara_actual_project_archive_ingested_at':ms['ingested_at'],'mara_05_model_open':anchor['mara_05_original_coverage_row'],
            'macys_XNYS_original_8K_replay_index':pin(macys),'macys_8K_preserved_accession_and_acceptance':index,
            'macys_8K_bounded_local_provenance':pin(external),
            'macys_02_03_actual_refusal':{'02':anchor['nyse_separate_negative']['02'],
                              '03':anchor['nyse_separate_negative']['03']['stderr']},
            'source_only_supports_issuer_case_not_spy':True,'nyse_open_05_stored_report_custody':pin(capture/'manifest.json'),
            'nyse_rows_by_query':records}


def run_native(out, observation, quote):
    protected=[etf_research.CATALOG,close_batches.AUTHORITY,managed_close.REGISTRY,ENGINE/'local/policies.sqlite3']
    pinned=[pin(p) for p in protected]
    need(not read(etf_research.CATALOG)['packets'],'FORMAL_ETF_CATALOG_NOW_HAS_APPROVED_REAL_ROWS')
    state=out/'private_portal'
    state.mkdir()
    db=state/'policies.sqlite3'
    with closing(sqlite3.connect((ENGINE/'local/policies.sqlite3').as_uri()+'?mode=ro',uri=True)) as src, closing(sqlite3.connect(db)) as dst:
        src.backup(dst)
    before=pin(db)
    def call(label, args, expected, cwd=ENGINE):
        argv=[sys.executable,'-B',*map(str,args)]
        done=subprocess.run(argv,cwd=cwd,capture_output=True,text=True,timeout=30)
        body=json.loads(done.stdout)
        ref=write(out/(label+'.json'),{'argv':argv,'actual_exit':done.returncode,'body':body,'stderr':done.stderr})
        need(done.returncode==2 and body.get('reason',body.get('status'))==expected,
             'UNEXPECTED_NATIVE_EXIT_OR_STATUS:'+label+':'+str(body))
        return ref
    stored=asset_research.prepare('spy-etf-close-20210730')
    real_run=stored['evidence']['source_run_id']
    history=LANES/'research/wave31/moderator_canonical'
    old_report=read(history/'report_summary.json')
    real_history=history/'state/asset_research_preview.sqlite3'
    read_origin=pin(real_history)
    preview=asset_research.AssetResearchPreview(real_history)
    visible=datetime.fromisoformat(old_report['available_at'])
    previous=preview.view(stored['case'],(visible-timedelta(microseconds=1)).isoformat())
    exact=preview.view(stored['case'],visible.isoformat())
    need(previous['status']=='not_yet_available' and exact['status']=='available' and exact['data']==stored
         and exact['data']==old_report['data'] and pin(real_history)==read_origin,
         'ORIGINAL_STORED_PORTAL_RECEIPT_OR_MICROSECOND_CUTOFF_DRIFT')
    native={
         '02_actual_asof':call('02_actual_asof',(LANES/'selection/selection.py','--etf-research-case',
                 'spy-etf-mom12m-202307-historical','--as-of',quote['15_45_snapshot_utc']),
                 'ETF_HISTORICAL_PROBE_CLOCK_MISMATCH',PROJECT),
         '02_original_earlier_pinned_cutoff':call('02_original_earlier_pinned_cutoff',(LANES/'selection/selection.py',
                 '--etf-research-case','spy-etf-mom12m-202307-historical','--as-of','2023-08-22T13:29:29.500Z'),
                 'ETF_HISTORICAL_ADMISSION_UNPROVEN',PROJECT),
         '03_actual_new_quote_evidence_exclusion':call('03_actual_archive_evidence_exclusion',('-m','domains.user_config.replay','--policy-db',db,
                 'start','--policy-scope','etf','--packet',observation['path'],'--packet-sha256',observation['sha256']),
                 'ETF_HISTORICAL_PACKET_NOT_APPROVED'),
         '04_publish_actual_stored_SPY_research_run':call('04_publish_actual_stored_SPY_research_run',('-m','domains.historical_performance.admitted',
                 '--state-dir',state,'publish','--source-run-id',real_run,'--event-upper-seq',stored['report']['event_upper_seq'],
                 '--experiment-id','spy-etf-close-20210730','--policy-scope','etf'),'ADMITTED_RUN_UNKNOWN'),
         'portal_research_catalog':denied('ASSET_RESEARCH_SOURCE_NOT_ALLOWLISTED',asset_research.prepare,
                                         'spy-etf-underlying-cboe-20230825-1545')}
    need(pin(db)==before and [pin(p) for p in protected]==pinned,'ORIGINAL_OR_PRIVATE_POLICY_CHANGED')
    need(read(Path(native['02_actual_asof']['path']))['body'].get('order_target') is None,'NO_REPLAY_TARGET_ALLOWED')
    accounting={'case':stored['case'],'run_id':real_run,'report_id':stored['report']['report_id'],
                'source_ledger_id':stored['report']['source_ledger_id'],'model_event_upper_seq':stored['report']['event_upper_seq'],
                'model_cash_credit_usd':stored['evidence']['modeled_pay_cash_credit_usd'],
                'exact_original_portal_sqlite':read_origin,'exact_original_portal_readback':pin(history/'report_summary.json'),
                'local_registered_at':exact['registered_at'],'first_portal_available_at':exact['available_at'],
                'before_portal_posting':previous,'at_portal_posting':exact['status'],
                'actual_historical_account_cash_posting':None,'same_quote_window':False}
    return {'original_entry_calls':native,'other_stored_SPY_account_reopened':accounting,'untouched_originals':pinned}


def main(out):
    out.mkdir()
    identity=read(RESEARCH/'RESULT.json')['business_evidence']['etf']['identity']
    need(identity['instrument_id']==ID and identity['listing_mic']=='ARCX' and identity['cusip']=='78462F103',
         'EXACT_ARCHIVED_05_SPY_IDENTITY')
    c=source_archive()
    funds=original_funds()
    decision=original_market_refusal(c,identity)
    control=equity_controls()
    quote=write(out/'ACTUAL_UNDERLYING_OBSERVATION_RESEARCH_ONLY.json',
        {'scope':'retained_demonstration_market_observation_only','identity':identity,'actual_archive':c,
         'separate_licensed_daily_funds_reference':funds,'source_receipt_gates':decision})
    roles=run_native(out,quote,c)
    evidence={'status':'ORIGINAL_SPY_UNDERLYING_ARCHIVE_AND_NATIVE_GATES_VERIFIED_NO_FORMAL_ADMISSION',
         'readback_at':datetime.now(timezone.utc).isoformat(),'actual_etf_id':ID,'local_market_observation':quote,
         'source_boundaries':{'authenticated_executable_ETF_quote':None,'original_historical_project_receive':None,
                             'exact_bid_ask_share_quantity':None,'executable_quote_venue':None,'actual_cash_or_share_posting':None},
         'two_equity_controls_and_05_source_policy':control,'native':roles,'formal_target_admission_or_report_added':0,
         'external_requests':0,'production_locks':0,'canonical_writes':0}
    print(json.dumps(write(out/'RESULT.json',evidence),ensure_ascii=False))


if __name__ == '__main__':
    name,=sys.argv[1:]
    need(re.fullmatch('audit_[A-Za-z0-9_]+',name),'NEW_ISOLATED_OUTPUT_NAME')
    sys.addaudithook(guard)
    main(HERE/name)
