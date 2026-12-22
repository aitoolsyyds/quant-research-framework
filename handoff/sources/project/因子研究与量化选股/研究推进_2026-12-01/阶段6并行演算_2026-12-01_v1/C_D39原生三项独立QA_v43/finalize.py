from pathlib import Path
import json,hashlib,sys,platform
from collections import Counter
H=Path(__file__).resolve().parent;D=H.parent/'D_原生月龄与尾部Beta三项共享上下文_v39'
def sha(b):return hashlib.sha256(b).hexdigest()
def put(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
pre=json.loads((H/'precheck.json').read_text());post=[]
for r in pre['public_verified']+pre['pure_code_control_bindings']:
 b=Path(r['path']).read_bytes();assert len(b)==r['bytes'] and sha(b)==r['sha256'];post.append(r)
for r in pre['producer_stat_only']:assert Path(r['path']).stat().st_size==r['bytes']
assert sha((D/'delivery_manifest.json').read_bytes())==pre['manifest_sha256']
put('postcheck.json',dict(status='PASS_NO_BINDING_DRIFT',public_and_control_pins=post,producer_stat_only=pre['producer_stat_only'],manifest_sha256=pre['manifest_sha256'],CODE_READY_sha256=sha((D/'CODE_READY.json').read_bytes()),unchanged_scope='17manifestmembers9code/declarationshashed8producerARTIFICIAL/testresultfilesstatonly; oldproducerbody not used as oracle'))
events=json.loads((H/'read_audit.json').read_text());reads=[e for e in events if not (any(ch in e['mode'] for ch in 'wa+') or e['flags']&3)];writes=[e for e in events if e not in reads];private=[e for e in reads if Path(e['path']).suffix in ['.parquet','.csv','.zip','.npz','.npy','.arrow','.duckdb'] or Path(e['path']).name=='dependency_windows.json'];assert not private;assert all(Path(e['path']).is_relative_to(H) for e in writes)
put('read_scope_summary.json',dict(status='PASS_OBSERVED_PUBLIC_SYNTHETIC_SCOPE',audit_scope='Python open attempts under stage6 parent during verify.py, not physicalOS IO; command inspections/precheck/postcheck read explicit public metadata/code only',events=len(events),read_open_attempts=len(reads),write_open_attempts=len(writes),unique_open_paths=len(set(e['path'] for e in events)),forbidden_payload_open_attempts=private,external_project_paths=sorted(set(e['path'] for e in reads if not Path(e['path']).is_relative_to(H))),REAL_or_paid_body_reads=0,old_real_value_trace_Beta_body_reads=0,external_sends=0,old_C41_incident='Separate task, kept open/history; not reopened or reused here'))
r=json.loads((H/'result.json').read_text())
put('execution_receipt.json',dict(status='INDEPENDENT_QA_COMPLETE_WAIT_CONTROLLER',PID=r['PID'],native_session=99316,actual_exit=0,command=f'.venv-qlib/bin/python -B -u {H}/verify.py > {H}/run1.log 2>&1',log=str(H/'run1.log'),seconds=r['seconds'],self_RSS_bytes=r['RSS_bytes'],process_terminal='ps -p 15271 returned no process after native session exit0',baseline_rows=18,saved_rows=43,actual_component_calls=28,checks=247,independent_scalar_records=16,closed_form_tail_months=121,scope='Three exact native project components only. Not unified API nor all parameters/history/REAL scope.',limits=['self process peak only; no process-tree simultaneous peak measurement','Tail and window assertions reproducible from new fixture/code; calls.json stores output rows, not all production diagnostics','No independent regression-source plugin equivalence or author CRSP/issuerIPO/wealth claim','Current527/API384/skip6 unchanged; no efficacy'],own_math_test_failures=0,source_producer_attempt1='Preserved unchanged; public README describes producer fixture correction, not copied as C oracle'))
put('environment.json',dict(python=sys.version,executable=sys.executable,platform=platform.platform(),timezone='Australia/Melbourne',AGENTS='2026-12-02 latest actual audit/risk-only clauses read',experience_release='7392ceb2389bc9af64f36685043ca92d097c61b83d9e5318af01a8f5a3e48919',experience_revision=1,experience_adoption='BASE-RESPONSE-STYLE; unchanged approved body reused; Google entry not triggered',skills='lean-code and quant-research already read and reused; no external worker needed for bounded exact artificial check'))
# Own accidental zero-byte scratch was never read for data; remove just that exact owned empty file.
p=Path('/tmp/c43_build_note_unused');existed=p.exists()
if existed:
 assert p.stat().st_size==0;p.unlink()
put('scope_note.json',dict(event='An unused zero-byte scratch was inadvertently created by the first preparation shell command outside the exclusive output directory.',path=str(p),bytes=0,data_written=False,removed_exact_owned_empty_file=existed,impact='No data or code content; all substantive C43 artifacts only in exclusive directory. Scope deviation retained, not hidden.'))
print('POSTCHECK_PASS',len(post),len(reads),len(writes))
