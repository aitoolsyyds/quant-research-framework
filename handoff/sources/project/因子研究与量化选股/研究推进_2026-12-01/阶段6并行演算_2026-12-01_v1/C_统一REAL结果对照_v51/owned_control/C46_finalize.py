from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo
import json,hashlib,sys,platform,collections,math
H=Path(__file__).resolve().parent;R=H/'run_real1'
def sha(b):return hashlib.sha256(b).hexdigest()
def put(n,x):
 b=(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n').encode();(H/n).write_bytes(b);return dict(path=str(H/n),bytes=len(b),sha256=sha(b))
p=json.loads((H/'readset_plan.json').read_text());ready=json.loads((H/'CODE_READY.json').read_text());r=json.loads((R/'result.json').read_text());m=json.loads((R/'source_outputs_manifest.json').read_text());rows=[]
for ref in ready['pins']+p['public_pins']:
 b=Path(ref['path']).read_bytes();assert len(b)==ref['bytes'] and sha(b)==ref['sha256']
for ref in m['files']:
 b=Path(ref['path']).read_bytes();assert len(b)==ref['bytes'] and sha(b)==ref['sha256'];rows+=json.loads(b)['rows']
keys=[(z['source_id'],z['security_id'],z['period_id']) for z in rows];assert len(keys)==15 and len(set(keys))==15 and set(keys)=={(s,'SHARADAR:'+str(n),p['period']) for s in p['source_ids'] for n in p['ids']}
effective=[]
for z in rows:
 assert z['origin']=='REAL' and z['test_only'] is False and z['score'] is None and z['actual_historical_publication_at'] is None and z['actual_historical_available_at'] is None
 assert z['RF_input_role']=='MONTHLY_RF_PERCENT_SAME_MONTH_DIV100_DIV21' and z['FF3_is_boolean_only'] and z['market_role']=='FF3_BOOL_DATE_MASK_ONLY_NO_MARKET_VALUE'
 assert z['economic_dependency_end'] is not None and z['research_use_not_before'] is not None
 assert datetime.fromisoformat(z['research_use_not_before'])<=datetime.fromisoformat(z['signal_available_at'])
 assert z['latest_required_assumed_or_modeled_at'] is None or datetime.fromisoformat(z['latest_required_assumed_or_modeled_at'])<=datetime.fromisoformat(z['signal_available_at'])
 if z['status']=='VALID':assert type(z['raw']) is float and math.isfinite(z['raw'])
 else:assert z['raw'] is None
 spec=next(s for s in p['specs'] if s['source_id']==z['source_id']);assert z['source_version']==spec['source_version'] and z['project_version']==spec['binding']['project_version']
 v=dict(z);v['original_component_status']=v['status'];v['status']={'VALID':'FINITE','NULL':'SOURCE_NULL','HELD':'HELD'}[v['status']];v['parameters']=spec['binding']['parameters'];v['variant_key']=spec['binding']['variant_key'];v['input_basis']=spec['binding']['input_basis'];v['native_security_id']=int(v['security_id'].split(':')[1]);effective.append(v)
view=put('effective_outputs.json',effective)
io=json.loads((R/'payload_IO.json').read_text());assert io['opens']==4 and io['bytes']==587920 and all(x['bytes']==pin['bytes'] and x['sha256']==pin['sha256'] and x['opens']==1 for x,pin in zip(io['reads'],p['payload']))
events=json.loads((R/'open_events.json').read_text());pay=[e for e in events if Path(e['path']).suffix in ['.parquet','.csv','.gz','.zip','.npz','.arrow','.duckdb'] or Path(e['path']).name=='dependency_windows.json'];assert len(pay)==4 and {x['path'] for x in pay}=={x['path'] for x in p['payload']}
assert all(Path(e['path']).is_relative_to(H) for e in events if any(c in e['mode'] for c in 'wa+') or e['flags']&3)
put('readback.json',dict(status='PASS_FIXED3_REAL5_INTERFACE_READBACK_PENDING_INDEPENDENT_NUMERIC_QA',keys=15,sources=5,normalized_states=dict(collections.Counter(z['status'] for z in effective)),raw_component_states=r['states'],effective_view=view,math_AST_normalization_equal=r['AST_math_equal'],all_economic_end_and_research_not_before_present=True,actual_publication_and_historical_available_NULL=True,full_namespace_claim=False,scope='3 fixed classes,202012, retrospective fixed202609 source only'))
put('IO_review.json',dict(status='PASS4_ONE_OPEN_SAMEBUFFER_SHA_DECODE',payload_IO=io,total_cap=1048576,RF_monthly_source=p['monthly_RF_declaration'],no_daily_monthly_RF_substitution=True,other_payload_paths=[],old_RF_proxy_csv_reads=0,original_bucket_Beta_old_factor_result_reads=0,runtime_project_open_attempts=len(events),limitation='Python open audit covers project after runner imports; public-code imports before it are declared pin reads. OS physicalIObytes not traced. Own new result readback separate from inputbody cap.',own_source_results_readback_bytes=sum(x['bytes'] for x in m['files'])))
put('execution_receipt.json',dict(status='COMPLETE_FIXED3_REAL_RF5_WAIT_CONTROLLER',at_melbourne=datetime.now(ZoneInfo('Australia/Melbourne')).isoformat(),PID=22839,native_exec_chunk='bea9b2',native_session=None,native_session_note='Native call completed in first response, no ongoing sessionhandle issued',actual_exit=0,command=f'.venv-qlib/bin/python -B -u {H}/run_real.py',log=str(R/'stdout.log'),seconds=r['seconds'],peak_self_RSS=r['peak_self_RSS'],sources=5,keys=15,normalized_states=dict(collections.Counter(z['status'] for z in effective)),payload_bytes=587920,payload_opens=4,independent_simple_literal_checks=r['literal_checks'],publication_unknown=True,retrospective_only=True,new_math_count=0,new_API_count=0,effects=0,failures=[],math_source_reuse='C37 calculate AST reused; output origin/scope literals and economic time diagnostic fields only. Context/request/known supplied REAL boundary replaced explicitly. Mathematical AST equal after exact boundary normalization, not proof of new data mapping by itself.'))
put('environment.json',dict(python=sys.version,executable=sys.executable,platform=platform.platform(),threads=2,AGENTS='2026-12-02 current audit-only rules, existing scope/permissions unchanged',external_models=False,new_downloads=False,new_services=False,label_IC_backtest_effects=0))
print('POSTCHECK15_PASS',dict(collections.Counter(z['status'] for z in effective)),r['literal_checks'])
