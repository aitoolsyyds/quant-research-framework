from pathlib import Path
import json,hashlib,sys,platform,datetime
from collections import Counter
H=Path(__file__).resolve().parent;N=H.parent;B=N/'B_有限窗口135统一接入_v27'
def sha(b):return hashlib.sha256(b).hexdigest()
def put(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
def read(n):return json.loads((H/n).read_text())
pre=read('precheck.json');post=[]
for r in pre['metadata_code_hash_verified']:
 p=Path(r['path']);b=p.read_bytes();assert len(b)==r['bytes'] and sha(b)==r['sha256'];post.append(r)
assert sha(Path(pre['manifest']['path']).read_bytes())==pre['manifest']['sha256']
skip=pre.get('stat_only_no_body_read',pre.get('excluded_body_stat_only',[]))
# Accommodate only the actual declared precheck field, not a broad file search.
if not skip:
 for k,v in pre.items():
  if isinstance(v,list) and v and isinstance(v[0],dict) and 'path' in v[0] and k!='metadata_code_hash_verified':skip=v
for r in skip:assert Path(r['path']).stat().st_size==r['bytes']
put('post_binding_check.json',dict(status='PASS_NO_DRIFT_PUBLIC14_AND_MANIFEST',metadata_code_hash_verified=post,body_stat_only=skip,no_B_writes=True))
logs=['attempt1/open_audit_failure.json','attempt2/open_audit_failure.json','attempt4/open_audit_failure.json','open_audit.json','supplement_open_audit.json'];events=[]
for n in logs:
 for e in read(n):events.append(dict(attempt=n,**e))
reads=[];writes=[]
for e in events:
 w=any(c in e['mode'] for c in 'wa+') or bool(e.get('flags',0)&3)
 (writes if w else reads).append(e)
private=[e for e in reads if Path(e['path']).suffix in {'.parquet','.csv','.zip','.npz','.npy','.arrow','.duckdb'} or Path(e['path']).name=='dependency_windows.json']
oldB=[e for e in reads if Path(e['path']).parent==B and Path(e['path']).name in {'component_receipt_ARTIFICIAL.json','feature_rows_ARTIFICIAL.json','open_audit.json','result.json'}]
assert not private and not oldB
assert all(Path(e['path']).is_relative_to(H) for e in writes)
sourcecounts=Counter(e['path'] for e in reads if not Path(e['path']).is_relative_to(H));est=sum(Path(p).stat().st_size*c for p,c in sourcecounts.items() if Path(p).exists())
put('IO_scope_audit.json',dict(status='PASS_OBSERVED_PROJECT_OPEN_SCOPE',audit_scope='Python open events under stage6 parent; not an OS-level physical-byte or entire-process-tree tracer',attempt_logs=logs,read_open_events=len(reads),write_open_events=len(writes),unique_external_project_files=len(sourcecounts),external_project_stat_size_times_open_count_estimate=est,estimate_is_not_actual_disk_bytes=True,external_project_open_counts=[dict(path=p,opens=c,stat_bytes=Path(p).stat().st_size if Path(p).exists() else None,exists_at_postcheck=Path(p).exists()) for p,c in sorted(sourcecounts.items())],forbidden_payload_open_events=private,B_old_artificial_output_read_events=oldB,writes_outside_C42=0,C41_prior_incident=dict(separate_task=True,reported_oldreal_files=1,reported_bytes=1324114,reopened_in_C42=False),new_fixture_origin='ARTIFICIAL independently generated',new_artificial_input_file_bytes=(H/'new_artificial_input.json').stat().st_size))
attempts=[]
for name,session in [('attempt1',86908),('attempt2',26856),('attempt4',9153)]:
 f=read(name+'/failure.json');attempts.append(dict(attempt=name,PID=f['PID'],session=session,exit_code=1,seconds=f['seconds'],RSS_bytes=f['RSS_bytes'],failure=f['traceback'].splitlines()[-1]))
attempts.append(dict(attempt='attempt3_syntax',session=None,PID=None,PID_limit='native wrapper PID was not captured',exit_code=1,body_reads=0,failure='IndentationError in QA check placement, run3.log preserved'))
r=read('result.json');s=read('supplement_result.json')
put('execution_receipt.json',dict(status='COMPLETE_LIMITED_ARTIFICIAL_INDEPENDENT_QA',main=dict(PID=r['PID'],session=66216,exit_code=0,log=str(H/'run5.log'),seconds=r['seconds'],RSS_bytes=r['RSS_bytes']),supplement=dict(PID=s['PID'],native_exec_exit=0,log=str(H/'supplement.log'),RSS_bytes=s['RSS_bytes']),earlier_attempts=attempts,scope=dict(new_source_calls=135,main_output_keys=624,source_kinds=r['kinds'],main_checks=r['checks'],supplement_checks=len(s['checks']),independent_main_literal_values=28,old249_representative_rows=10,old249_full_replay=False,REAL_paid_oldvalue_trace_Beta_reads=0,effects=0,new_math_count=0),commands=[f'.venv-qlib/bin/python -B -u {H}/verify.py > {H}/run5.log 2>&1',f'.venv-qlib/bin/python -B -u {H}/check_supplement.py > {H}/supplement.log 2>&1'],resource_limit='Separate self process peaks only; no simultaneous process-tree peak measured. Main 317800448B, supplemental small; no child numerical worker spawned.',remaining_observation='Registry.request nested dict aliasing: same-instance mutable request ownership; calculator fresh-registry gate rejects changed request before loader. Frozen B27 unchanged.'))
put('environment.json',dict(python=sys.version,executable=sys.executable,platform=platform.platform(),timezone='Australia/Melbourne',scope='public code and synthetic ARTIFICIAL only',adopted_rules='2026-12-02 latest user AGENTS: audit/risk record; no new self-built blocking or authorization protocol',skills_reused=['lean-code','quant-research'],experience_release='7392ceb2389bc9af64f36685043ca92d097c61b83d9e5318af01a8f5a3e48919',experience_revision=1))
print('frozen_preparation',len(post),len(skip),len(reads),len(writes),est)
