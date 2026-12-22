"""Verify/freeze local review artifacts only;no source/API/browser/Goal mutations."""
import csv,hashlib,json,math
from collections import Counter
from datetime import datetime,timezone
from pathlib import Path
import numpy as np
import pyarrow.parquet as pq
ROOT=Path(__file__).resolve().parent;SRC=ROOT.parent/'Sharadar全历史_2026-12-01'
MANIFEST=ROOT/'review_batch_v1_manifest.json'

def sha(p):return hashlib.sha256(p.read_bytes()).hexdigest()
def load(name):return json.loads((ROOT/'derived'/name).read_text())
def csvrows(name):
    with (ROOT/'derived'/name).open() as f:return list(csv.DictReader(f))

def main():
    if MANIFEST.exists():raise SystemExit('Review batch already frozen;do not overwrite')
    price=load('full_price_quality_summary.json');fund=load('full_fundamental_quality_summary.json');purpose=load('purpose_batch_summary.json')
    assert price['counts']['rows']==45635360 and price['duplicate_key_groups']==0
    assert all(price['counts'][k]==0 for k in ['bad_open','bad_high','bad_low','bad_close','bad_volume','bad_closeadj','bad_closeunadj','bad_ohlc_order'])
    assert fund['counts']['rows']==3240442 and fund['counts']['invalid_source_primary_key_rows']==0 and fund['duplicate_primary_key_groups']==0
    assert fund['native_ARY_input_rows']==186111
    u=ROOT/'derived/monthly_eligibility_native.parquet';uf=pq.ParquetFile(u);assert uf.metadata.num_rows==4041984
    states=Counter();eligible=Counter();allkeys=[];evidence=Counter();quote_missing=0
    for b in uf.iter_batches(columns=['permaticker','score_month','eligibility_reason','eligible','venue_has_paired_history_events','has_exact_month_end_price']):
        d=b.to_pydict();ids=np.asarray(d['permaticker'],dtype=np.int64);m=np.asarray(d['score_month'],dtype=np.int64)
        allkeys.append(ids*1000000+m)
        for i,state in enumerate(d['eligibility_reason']):
            states[state]+=1
            if d['eligible'][i]:
                eligible[int(m[i])]+=1;evidence['paired_history' if d['venue_has_paired_history_events'][i] else 'explicit_no_omitted_events_backcast_assumption']+=1
                quote_missing+=not d['has_exact_month_end_price'][i]
    keys=np.concatenate(allkeys);assert len(np.unique(keys))==len(keys)
    assert dict(states)==purpose['status_counts'] and sum(eligible.values())==489780 and min(eligible.values())==2266 and max(eligible.values())==3297
    # Actual boundary/protection checks from materialized monthly rows.
    checks=[('AEP',201909,'NOT_NASDAQ_AT_MONTH_END'),('AEP',202010,'ELIGIBLE_VENDOR_RECONSTRUCTION'),
      ('PLTR',202410,'NOT_NASDAQ_AT_MONTH_END'),('PLTR',202411,'ELIGIBLE_VENDOR_RECONSTRUCTION'),
      ('BBBYQ',202304,'ELIGIBLE_VENDOR_RECONSTRUCTION'),('BBBYQ',202305,'AFTER_SOURCE_LAST_TRADE_EXIT'),
      ('ACETQ',201903,'ELIGIBLE_VENDOR_RECONSTRUCTION'),('ACETQ',201904,'AFTER_SOURCE_LAST_TRADE_EXIT'),
      ('NVMI',202512,'UNKNOWN_FOREIGN_CERTIFICATE_TYPE'),('BKHAU',202510,'EXCLUDED_EXPLICIT_UNIT_SECURITY')]
    cases=pq.read_table(u,filters=[('ticker_canonical','in',sorted({x[0] for x in checks}))]).to_pylist()
    for sym,m,expected in checks:assert next(r for r in cases if r['ticker_canonical']==sym and r['score_month']==m)['eligibility_reason']==expected
    master=csvrows('security_master_native.csv');byname={r['ticker']:r for r in master}
    assert byname['GOOG']['permaticker']!=byname['GOOGL']['permaticker']
    ary=ROOT/'derived/ARY_inputs_native.parquet';ar=pq.ParquetFile(ary);assert ar.metadata.num_rows==186111
    arystats=Counter();aryyears=[]
    for b in ar.iter_batches(columns=['permaticker','date','reportperiod','dimension','assets','available_after_close_utc']):
        for r in b.to_pylist():
            arystats['rows']+=1;assert r['dimension']=='ARY' and r['permaticker'] is not None
            assert r['date']>=r['reportperiod']
            assert r['available_after_close_utc'] and r['available_after_close_utc'].date()>r['date']
            arystats['finite_assets']+=r['assets'] is not None and math.isfinite(r['assets'])
            arystats['positive_assets']+=r['assets'] is not None and math.isfinite(r['assets']) and r['assets']>0
            aryyears.append(r['reportperiod'].isoformat())
    arystats['warmup_pre2008_rows']=sum(y<'2008-01-01' for y in aryyears)
    prices=ROOT/'derived/prices_boundaries_native.parquet';pf=pq.ParquetFile(prices);assert pf.metadata.num_rows==2683000
    unmatched=0
    for b in pf.iter_batches(columns=['permaticker']):unmatched+=b.column(0).null_count
    assert unmatched==0
    actions=ROOT/'derived/actions_native_inputs.parquet';assert pq.ParquetFile(actions).metadata.num_rows==723993
    cash=load('AAPL_cash_basis_primary_crosscheck.json');assert len(cash)==8 and all(r['passed'] for r in cash)
    assert len(load('primary_verified_terminal_rights_native_ids.json'))==7
    cancel=load('BBBYQ_primary_cancellation_right.json');assert cancel['cash_right_USD']==0 and cancel['economic_event_date']=='2023-09-29'
    sources=load('source_receipts_snapshot.json')['sources']
    for r in sources:assert Path(r['path']).stat().st_size==r['bytes']
    method=ROOT.parents[1]/'中控/Sharadar首对研究方法独立裁定_v1.json'
    # Make the exact consumer interface reviewable before freezing file hashes.
    interface=dict(version='sharadar-purpose-batch-v1',source_directory=str(SRC.resolve()),
      source_bindings=sources,method_decision=dict(path=str(method.resolve()),sha256=sha(method)),
      security_namespace='SHARADAR:<permaticker>;CSV numeric text andParquet int64 normalize by exact numeric identity,not CIK orCRSP PERMNO',
      datasets={k:str((ROOT/'derived'/v).resolve()) for k,v in {
       'security_master':'security_master_native.csv','eligibility':'monthly_eligibility_native.parquet','coverage':'monthly_eligibility_coverage.csv',
       'quotes':'prices_boundaries_native.parquet','actions':'actions_native_inputs.parquet','annual_assets':'ARY_inputs_native.parquet',
       'schedule':'monthly_schedule_inputs.csv','issuer_company_factor_bridges':'issuer_factor_bridges.csv',
       'financial_reliability_notices':'financial_nonreliance_notices.csv','KHC_asset_version_overlay':'KHC_Assets_original_correction_overlay.json',
       'primary_terminal_rights':'primary_verified_terminal_rights_native_ids.json','BBBYQ_verified_cancellation':'BBBYQ_primary_cancellation_right.json',
       'rights_use_exceptions':'rights_dependent_use_exceptions.json'}.items()},
      calendar=dict(path=str((ROOT.parent/'纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz').resolve()),
                    provenance=str((ROOT.parent/'纳斯达克免费数据获取_2026-11-30/derived/calendar_provenance.json').resolve())),
      quote_mode='Single fixed-snapshot split-adjusted units;cash dividends same adjusted basis;do not multiply normalized shares for split again',
      availability='First session strictly after input date,after its close;additional1/2session sensitivity. ARY columns materialized;derive same rule forquote dates from calendar. No claim measured API delivery.',
      membership_assumptions=['Complete vendor event history within provider coverage','No-event last-listed venue backcast explicitly flagged','Historical SIC6798 proxy andexplicit unit events;foreign certificate type unknown retained'],
      counters=dict(eligible_security_months=489780,monthly_eligible_min=2266,monthly_eligible_max=3297,annual_input_rows=186111,quote_boundary_rows=2683000),
      data_status='LOCAL_QA_AND_LIMITED_CASE_PASS_CONDITIONAL_PURPOSE_ACCEPTANCE_PENDING',
      restrictions=['No formal factor tests orwealth labels computed','No automatic Goal restart','No public raw redistribution orAPI credentials','Unknown terminal/election/CVR values remain missing,not zero'])
    (ROOT/'batch_interface.json').write_text(json.dumps(interface,ensure_ascii=False,indent=2)+'\n')
    result=dict(status='LOCAL_INPUT_QA_BOUNDARY_AND_SOURCE_BINDING_PASS',universe_rows=len(keys),unique_security_month_keys=len(keys),
       eligible_security_months=sum(eligible.values()),eligible_months=len(eligible),venue_evidence_counts=dict(evidence),
       eligible_rows_without_exact_month_end_quote=quote_missing,ARY_input_quality=dict(arystats),ARY_reportperiod_min=min(aryyears),ARY_reportperiod_max=max(aryyears),
       strict_boundary_cases=len(checks),AAPL_primary_cash_checks=8,primary_terminal_case_packets=7,
       source_snapshots_size_matches=len(sources),large_source_hashes_inherited=True,controller_independent_acceptance='PENDING',
       source_research_method_PASS_is_not_this_data_PASS=True,no_formal_factor_evaluation=True,no_API_or_browser_or_Goal_mutation=True)
    (ROOT/'evidence/local_purpose_verification.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
    excluded={'prices_month_boundaries.parquet','ARY_native_inputs.parquet'}
    files=[]
    for p in sorted(ROOT.rglob('*')):
        if not p.is_file() or '__pycache__' in p.parts or p.name in excluded or p.suffix=='.partial':continue
        files.append(dict(path=str(p.resolve()),relative_path=str(p.relative_to(ROOT)),bytes=p.stat().st_size,sha256=sha(p)))
    frozen=dict(version='Sharadar-review-purpose-v1',frozen_at_utc=datetime.now(timezone.utc).isoformat(),artifacts=files,
       source_bindings=sources,local_checks=result,excluded_intermediates=sorted(excluded),
       scope='Completed existing local review only.Goal cleared,no ongoing formalexperiment/download/browser task.')
    MANIFEST.write_text(json.dumps(frozen,ensure_ascii=False,indent=2)+'\n')
    for r in files:assert sha(Path(r['path']))==r['sha256']
    receipt=dict(manifest=str(MANIFEST.resolve()),manifest_sha256=sha(MANIFEST),artifacts=len(files),artifact_bytes=sum(r['bytes'] for r in files),
      local_verification=result,mismatches=0)
    (ROOT/'review_batch_v1_receipt.json').write_text(json.dumps(receipt,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps(receipt,ensure_ascii=False,indent=2))

if __name__=='__main__':main()
