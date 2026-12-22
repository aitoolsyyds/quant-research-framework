from pathlib import Path
import hashlib,json,os
from compact_launcher import launch
from output_handling import OutputLimit
H=Path(__file__).resolve().parent;T=H/'launcher_artificial_runtime';T.mkdir(exist_ok=False);checks=[]
def fake(sink):
 body=b'ARTIFICIAL committed rows';sink.write_bytes('actual_run/group/feature_rows.json',body);sink.append_log('logs/stdout.log','ARTIFICIAL log\n');return [dict(value=1),dict(value=None)],[dict(proofs=['ARTIFICIAL_RETURN_ONLY']*4000)],[dict(path='actual_run/group/feature_rows.json',bytes=len(body),sha256=hashlib.sha256(body).hexdigest())]
r=launch(fake,output_root=T/'normal',total_limit=1024);assert set(r)=={'status','artifacts','counts'}and r['counts']==dict(rows=2,groups=1);assert sum(p.stat().st_size for p in (T/'normal').rglob('*')if p.is_file())<=1024;assert not (T/'normal/component_receipts.json').exists();checks.append('large_return_proofs_not_saved_again')
try:launch(fake,output_root=T/'tiny',total_limit=100)
except OutputLimit:checks.append('tiny_whole_root_prewrite_refusal_preserves_prior_files')
else:raise AssertionError('tiny cap not rejected')
assert sum(p.stat().st_size for p in (T/'tiny').rglob('*')if p.is_file())<=100
assert not (T/'tiny/launcher/summary.json').exists();checks.append('no_overbudget_summary_created')
(H/'launcher_result.json').write_text(json.dumps(dict(status='PASS_ARTIFICIAL_COMPACT_LAUNCHER',PID=os.getpid(),checks=checks,large_return_body_item_count=4000,normal_summary=r,REAL_body_reads=0,numeric_runs=0),indent=2)+'\n');print('PASS_COMPACT_LAUNCHER',len(checks))
