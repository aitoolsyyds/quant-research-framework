from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo
import json,hashlib,sys,platform,collections,math
H=Path(__file__).resolve().parent;RUN=H/'run_real1'
def put(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
def sha(b):return hashlib.sha256(b).hexdigest()
p=json.loads((H/'plan.json').read_text());ready=json.loads((H/'CODE_READY.json').read_text());r=json.loads((RUN/'result.json').read_text());mf=json.loads((RUN/'source_outputs_manifest.json').read_text());keys=set();counts=collections.Counter();profiles=[];seedcounts=collections.Counter();snapshots=set();statesByNative={};source_set=set();finitekinds=collections.Counter()
for ref in ready['code_pins']+p['public_pins']:
 b=Path(ref['path']).read_bytes();assert len(b)==ref['bytes'] and sha(b)==ref['sha256'],ref['path']
for ref in mf['files']:
 b=Path(ref['path']).read_bytes();assert len(b)==ref['bytes'] and sha(b)==ref['sha256'];rows=json.loads(b)
 for row in rows:
  sid=row['source_id'];source_set.add(sid);key=(sid,row['security_id'],row['period_id'],row['component_id']);assert key not in keys;keys.add(key)
  assert row['origin']=='REAL' and row['test_only'] is False and row['score'] is None and row['actual_available_at'] is None and row['actual_published_at'] is None
  assert row['native_security_id'] in p['ids'] and row['security_id']=='SHARADAR:'+str(row['native_security_id']) and row['period_id']=='202012'
  assert row['parameters']==p['records'][sid]['parameters'] and row['route_id']==p['records'][sid]['selected_route_id'] and row['source_version']==p['records'][sid]['source_version']
  assert row['input_packet_sha256']==p['packet']['sha256'] and row['source_snapshot_ids'];snapshots.update(row['source_snapshot_ids'])
  assert row['latest_input_available_at'] is None or datetime.fromisoformat(row['latest_input_available_at'])<=datetime.fromisoformat(row['signal_available_at'])
  if row['status']=='FINITE':assert type(row['raw']) is (int if row['scalar_kind']=='integer' else float) and math.isfinite(row['raw']);finitekinds[row['scalar_kind']]+=1
  else:assert row['raw'] is None
  assert all(type(v) is list and len(v)==2 and type(v[0]) is int and v[1] in p['mask'] for v in row['dependency_locators'])
  counts[row['status']]+=1;statesByNative.setdefault(row['security_id'],collections.Counter()).update([row['status']])
  if 'seed_identity' in row:
   seedcounts[row['seed_identity']['seed_date']]+=1
   if sid=='TALIB::STC':assert row['seed_identity']['seed_date']=='1997-12-31';profiles.append(dict(source_id=sid,security_id=row['security_id'],seed=row['seed_identity']['seed_date'],status=row['status'],reason_codes=row['reason_codes']))
assert source_set==set(p['source_ids']) and len(keys)==mf['expected_output_keys']==948 and counts==collections.Counter(r['states']) and not r['errors']
ev=json.loads((RUN/'project_open_events.json').read_text());payload=[e for e in ev if Path(e['path']).suffix in ['.parquet','.csv','.zip','.npz','.npy','.arrow','.duckdb'] or Path(e['path']).name=='dependency_windows.json'];assert len(payload)==1 and payload[0]['path']==p['packet']['path'];assert not any((any(ch in e['mode'] for ch in 'wa+') or e['flags']&3) and not Path(e['path']).is_relative_to(H) for e in ev)
io=json.loads((RUN/'paid_IO.json').read_text());assert io['opens']==1 and io['total_bytes']==286372 and io['reads'][0]['sha256']==p['packet']['sha256']
put('output_readback.json',dict(status='PASS_REAL_INTERFACE_READBACK_NOT_INDEPENDENT_NEW_MATH_ORACLE',source_ids=265,unique_output_keys=len(keys),states=dict(counts),finite_kinds=dict(finitekinds),states_by_native={k:dict(v) for k,v in statesByNative.items()},source_snapshots=sorted(snapshots),seed_output_counts=dict(seedcounts),STC_original_route=profiles,exact_params_source_version_route_keys=True,actual_times_null=True,latest_clocks_not_after_signal=True,compact_locator_format='[grid_ordinal, source_field], joined against input_locator_index.json; all original source namespace/file/ordinal metadata retained there'))
put('IO_review.json',dict(status='PASS_ONE_ACCEPTED_PAYLOAD_OPEN',paid_IO=io,actual_packet_bytes=286372,read_cap=524288,other_payload_paths=[],project_open_attempts=len(ev),runtime_audit='Python project open attempts after runner imports, not kernel/OS physicalIObytes; pre-read bridge imports use explicit public code/declarations only',source_snapshot_relabel=False,original_source_rehash=0,output_files_size=sum(q.stat().st_size for q in RUN.iterdir() if q.is_file()),source_or_old_real_result_reads=0,effects=0))
put('execution_receipt.json',dict(status='DELIVERED_REAL265_SCOPE_WAIT_CONTROLLER',at_melbourne=datetime.now(ZoneInfo('Australia/Melbourne')).isoformat(),PID=18316,native_session=68033,actual_exit=0,command=f'.venv-qlib/bin/python -B -u {H}/run_real.py',stdout_log=str(RUN/'stdout.log'),progress=str(RUN/'progress.json'),seconds=r['seconds'],peak_self_RSS_at_result=r['peak_self_RSS'],observed_terminal_peak_self_RSS=391266304,Arrow_bytes=r['Arrow_bytes'],paid_body_reads=1,paid_bytes=286372,sources=265,output_rows=948,states=dict(counts),source_errors=0,process_terminal='native session actualexit0 and ps18316 no live process',API_count_increment=0,math_count_increment=0,coverage='3fixednative/202012/fixedsnapshot only; no wholehistory/universe or efficacy claim',development_failures=[dict(log='boundary_run1.log',exit=1,paid_body_reads=0,reason='QA mistakenly equated ARTIFICIAL component registration project with original mathematical project. Added explicit profile alignment, math unchanged.'),dict(log='preflight1.log',status='261/265 role metadata expanded',paid_body_reads=0,reason='HT four have no expanded role in A44; exact original run.py line57 inReal->stocks.close reused, not inferred or a prefix fallback.')]))
put('environment.json',dict(python=sys.version,executable=sys.executable,platform=platform.platform(),thread_budget=2,installed_environment='.venv-qlib',AGENTS='2026-12-02 latest audit-only rules adopted; no new approval gate; true task/native restrictions preserved',skills=['lean-code (current body reread)','quant-research (applicable prior full read reused)'],external_models=False,new_services=False,new_downloads=False,independent_evidence='Artificial literal SMA/MOM/RSI and typed boundaries only; REAL uses already accepted pure kernels and output/schema readback, pending controller independent REAL numerical check'))
print('REAL265_READBACK_PASS',len(keys),dict(counts))
