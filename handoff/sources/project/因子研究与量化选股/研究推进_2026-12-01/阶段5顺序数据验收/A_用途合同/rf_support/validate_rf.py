from pathlib import Path
import json,hashlib,datetime
from rf_reader import RFReader,RFAvailabilityError
O=Path(__file__).resolve().parent
q=json.loads((O/'qc_report.json').read_text());assert not q['study_plus_warmup']['daily_missing'];assert not q['study_plus_warmup']['monthly_missing'];assert q['independent_daily_RF_3factor_vs5factor']['unequal_count']==0;assert not q['daily_to_monthly_rounding_QC']['incompatible_months'];assert not q['monthly_to_annual_unit_QC']['incompatible_years']
for z in json.loads((O/'input_manifest.json').read_text()):assert hashlib.sha256(Path(z['path']).read_bytes()).hexdigest()==z['sha256']
m=json.loads((O.parent/'delivery_manifest.json').read_text());assert len(m['files'])==20;assert all(hashlib.sha256(Path(z['path']).read_bytes()).hexdigest()==z['sha256'] for z in m['files'])
r=RFReader('JKP_FF_MONTHLY_DIV21_FALLBACK_VINTAGE_202609');assert r.get('2025-12-31',purpose='retrospective_covariate_qc')['rf_decimal'] is not None;assert r.get('1996-12-31',purpose='retrospective_covariate_qc')['rf_decimal'] is None
for kw in [{},{'historical_available_after':'2025-12-02T00:00:00+00:00','decision_timestamp':'2025-12-02T01:00:00+00:00'},{'historical_available_after':'2026-01-02T00:00:00+00:00','decision_timestamp':'2026-01-01T00:00:00+00:00'}]:
 try:r.get('2025-12-01',purpose='historical_known_input',**kw)
 except RFAvailabilityError:pass
 else:raise AssertionError('unsafe clock accepted')
# Artificial caller timestamp tests only; no assertion this receipt exists historically.
r.get('2025-12-01',purpose='historical_known_input',historical_available_after='2026-01-02T00:00:00+00:00',decision_timestamp='2026-01-03T00:00:00+00:00')
v={'status':'PASS_RF_QC_AND_READER_MECHANICS_ONLY','original_A5_frozen_files_verified':20,'all_20_unchanged':True,'input_hashes_match':True,'calendar_coverage_and_RF_crosschecks_pass':True,'missing_date_returns_none':True,'unknown_availability_rejected':True,'intramonth_future_month_RF_rejected':True,'available_after_decision_rejected':True,'synthetic_clock_only_not_real_vintage_acceptance':True,'new_factor_or_ret_exc_computation':False,'executed_commands':['python3 build_rf.py','python3 validate_rf.py'],'version':'A5_RF_SUPPORT_v1','source_commit':'8477adf3071e5e79bcae18d0c11e2cf2fd1f84be','stage5_overall_acceptance':None}
(O/'validation_report.json').write_text(json.dumps(v,ensure_ascii=False,indent=2)+'\n');print(json.dumps(v,ensure_ascii=False))
