from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo
import json,hashlib,sys,platform,collections,math
H=Path(__file__).resolve().parent;R=H/'run_real1'
def sha(b):return hashlib.sha256(b).hexdigest()
def put(n,x):
 b=(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n').encode();(H/n).write_bytes(b);return dict(path=str(H/n),bytes=len(b),sha256=sha(b))
p=json.loads((H/'plan.json').read_text());ready=json.loads((H/'CODE_READY.json').read_text());r=json.loads((R/'result.json').read_text());m=json.loads((R/'source_outputs_manifest.json').read_text());rows=[]
for ref in ready['pins']+p['public_pins']:
 b=Path(ref['path']).read_bytes();assert len(b)==ref['bytes'] and sha(b)==ref['sha256']
for ref in m['files']:
 b=Path(ref['path']).read_bytes();assert len(b)==ref['bytes'] and sha(b)==ref['sha256'];rows+=json.loads(b)
expected={(s,n,p['period']) for s in p['source_ids'] for n in p['ids']+([p['long_id']] if s in p['long11'] else [])};keys=[(z['source_id'],z['native_security_id'],z['period_id']) for z in rows];assert len(keys)==len(set(keys)) and set(keys)==expected and len(rows)==179 and not r['errors']
for z in rows:
 assert z['origin']=='REAL' and z['test_only'] is False and z['score'] is None and z['actual_published_at'] is None and z['actual_available_at'] is None
 assert z['security_id']=='SHARADAR:'+str(z['native_security_id']) and z['source_version']==p['mapping'][z['source_id']]['source_version']
 assert z['latest_input_available_at'] is None or datetime.fromisoformat(z['latest_input_available_at'])<=datetime.fromisoformat(z['signal_available_at'])
 if z['status']=='FINITE':assert type(z['raw']) in [int,float] and math.isfinite(z['raw'])
 else:assert z['raw'] is None
io=json.loads((R/'paid_IO.json').read_text());assert io['opens']==2 and io['bytes']==432428 and all(x['opens']==1 and x['sha256']==pin['sha256'] and x['bytes']==pin['bytes'] for x,pin in zip(io['reads'],p['packets']))
ev=json.loads((R/'open_events.json').read_text());payload=[e for e in ev if Path(e['path']).suffix in ['.parquet','.csv','.zip','.npz','.npy','.arrow','.duckdb'] or Path(e['path']).name=='dependency_windows.json'];assert len(payload)==2 and {x['path'] for x in payload}=={x['path'] for x in p['packets']};assert not any((any(c in e['mode'] for c in 'wa+') or e['flags']&3) and not Path(e['path']).is_relative_to(H) for e in ev)
# Emission metadata clarification, no numerical rerun or mutation of actual run/code.
units={s:dict(output_unit='DECIMAL_PRICE_INDEX_RETURN',input_role_units={'stocks.closeadj':'VENDOR_DISTRIBUTION_ADJUSTED_USD_INDEX','stocks.date':'SESSION_DATE'}) for s in p['monthly48']}
high_contract=json.loads((H.parent/'A_市场66与月窗组件_v8/High52_contract.json').read_text())
units['OSAP:2026.10:High52']=dict(approved_math_project_version=high_contract['execution_version'],output_unit='DIMENSIONLESS_PRICE_RATIO',input_role_units={'stocks.close':'USD_PER_SNAPSHOT_SPLIT_SHARE'},cfacpr_applied_again=False)
for s in p['economic8']:
 if s.endswith(':Price'):u='LOG_OF_NOMINAL_USD_PER_EVENT_DATE_SHARE';fields={'stocks.closeunadj':'USD_PER_EVENT_DATE_SHARE'}
 elif s=='JKP153:prc':u='USD_PER_EVENT_DATE_SHARE';fields={'stocks.closeunadj':'USD_PER_EVENT_DATE_SHARE'}
 elif s.endswith(':MaxRet'):u='DECIMAL_DAILY_PRICE_INDEX_RETURN';fields={'stocks.closeadj':'VENDOR_DISTRIBUTION_ADJUSTED_USD_INDEX'}
 elif s.endswith(':ReturnSkew'):u='DIMENSIONLESS_POPULATION_SKEWNESS';fields={'stocks.closeadj':'VENDOR_DISTRIBUTION_ADJUSTED_USD_INDEX'}
 elif s.endswith(':VolumeTrend'):u='PER_CALENDAR_MONTH_NORMALIZED_VOLUME_SLOPE';fields={'stocks.volume':'SNAPSHOT_SPLIT_SHARES'}
 else:u='DIMENSIONLESS_DAILY_LOG_PRICE_VOLATILITY' if s=='JKP-EXT251:rvolhl_21d' else 'DIMENSIONLESS_SPREAD';fields={**{f:'USD_PER_SNAPSHOT_SPLIT_SHARE' for f in ['stocks.high','stocks.low','stocks.close']},'stocks.volume':'SNAPSHOT_SPLIT_SHARES'}
 units[s]=dict(output_unit=u,input_role_units=fields)
assert set(units)==set(p['source_ids']);unitref=put('role_unit_overlay.json',dict(version='C45_ROLE_UNIT_SEPARATION_METADATA_V1',sources=units))
effective=[]
for z in rows:
 v=dict(z);v['input_contract_unit_legacy']=v.pop('unit');v.update(units[z['source_id']]);
 if 'approved_math_project_version' in v:v['emission_project_version_legacy']=v['project_version'];v['project_version']=v['approved_math_project_version']
 v['metadata_overlay_version']='C45_ROLE_UNIT_SEPARATION_METADATA_V1';effective.append(v)
viewref=put('effective_outputs.json',effective)
put('unit_metadata_addendum.json',dict(status='METADATA_CLARIFIED_VIEW_PENDING_CONTROLLER',issue='Original D29 spec.unit denotes INPUT unit. C45 first emission copied it into ambiguous unit, making High52 input USD_PER_SHARE look like output currency unit; economic8 retained generic bound project units.',resolution='Immutable explicit per-source output_unit and input_role_units overlay/view; original actual run code/rows untouched. No raw/status/clock/parameters/source changes; High52 project label clarified to exact approved execution_version, old descriptive alias retained.',effective_view=viewref,unit_overlay=unitref,original_output_manifest=str(R/'source_outputs_manifest.json'),all179_raw_state_clock_params_source_values_preserved=True,High52_project_label_clarification='Use exact approved High52 execution_version rather than the descriptive emission alias; original alias kept as emission_project_version_legacy in effective view'))
put('output_readback.json',dict(status='PASS179_SCHEMA_KEYS_VALUES_CLOCKS_WITH_UNIT_VIEW_ADDENDUM',sources=56,keys=179,states=dict(collections.Counter(z['status'] for z in rows)),HELD=[dict(source_id=z['source_id'],native_id=z['native_security_id'],reason=z['reason']) for z in rows if z['status']=='HELD'],ALXN11_states=dict(collections.Counter(z['status'] for z in rows if z['native_security_id']==197642)),literal_checks=r['literal_checks'],effective_view=viewref))
put('IO_review.json',dict(status='PASS_EXACT_TWO_PAYLOAD_OPENS',REAL_input_IO=io,payload_cap=1048576,rows=23156,Arrow_bytes=r['Arrow_bytes'],project_open_events=len(ev),other_paid_or_old_real_body_paths=[],postrun_own_new_source_results_readback_bytes=sum(x['bytes'] for x in m['files']),scope='Input-body budget separate from public controls/code and own newly created outputs readback. Python audit covers runtime project open attempts, not OS physicalIObytes. No original bucket or former real answer read.'))
put('execution_receipt.json',dict(status='COMPLETE_REAL56_WITH_UNIT_METADATA_ADDENDUM_WAIT_CONTROLLER',at_melbourne=datetime.now(ZoneInfo('Australia/Melbourne')).isoformat(),PID=20720,native_exec_chunk='c09a1f',native_session=None,native_session_note='Process completed within first native exec call; actualexit0 was returned immediately, no ongoing session ID issued.',actual_exit=0,seconds=r['seconds'],peak_self_RSS_at_result=r['peak_self_RSS'],observed_terminal_self_RSS=246415360,command=f'.venv-qlib/bin/python -B -u {H}/run_real.py',log=str(R/'stdout.log'),sources=56,keys=179,states=r['states'],source_errors=0,literal_checks=11,paid_IO=io,process_terminal='Native actualexit0; ps20720 no live process',development_events=[dict(action='First preflight command used 市場 instead of 市场 in path',actual_exit=2,payload_opens=0,remedy='Corrected command path, source unchanged'),dict(action='Postrun unit metadata review',issue='High52 input unit was ambiguous output unit; economic units generic',remedy='Explicit immutable unit overlay/view, original code and run preserved')],math_count_added=0,API_count_added=0,scope='3fixed IDs plus ALXN only11 accepted long cases; no parameterfamily/wholehistory/allpool or efficacy claim'))
put('environment.json',dict(python=sys.version,executable=sys.executable,platform=platform.platform(),threads=2,AGENTS='Latest2026-12-02 audit-only mode and current authorization; no new approval gate',external_models=False,new_services=False,source_download=False,labels_IC_backtests_effects=0))
print('POST179_PASS',len(rows),dict(collections.Counter(z['status'] for z in rows)),viewref['bytes'])
