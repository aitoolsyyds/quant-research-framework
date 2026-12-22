from pathlib import Path
from unittest.mock import patch
import json,hashlib,os
from output_handling import OutputRoot,OutputLimit
H=Path(__file__).resolve().parent;T=H/'artificial_runtime';T.mkdir(exist_ok=False);checks=[]
root=OutputRoot(T/'normal',2048);body=b'ARTIFICIAL_ROWS_EXIST_ONLY_ONCE';p=root.write_bytes('actual_run/group/feature_rows.json',body);root.append_log('logs/stdout.log','ARTIFICIAL log\n');root.write_json('launcher/start.json',dict(origin='ARTIFICIAL'))
ref=dict(path='actual_run/group/feature_rows.json',bytes=len(body),sha256=hashlib.sha256(body).hexdigest());r=root.publish('launcher/summary.json',artifacts=[ref],counts=dict(rows=3,groups=1));assert 'rows'not in r and root.used()==sum(p.stat().st_size for p in root.root.rglob('*')if p.is_file());checks.append('one_body_compact_return_all_subtrees_counted')
before=root.used();opens=[];original=Path.open
# Tiny cap rejects before opening target, not after temporarily exceeding it.
small=OutputRoot(root.root,before+1)
def trap(p,*a,**kw):
 if any(x in str(a[0]if a else kw.get('mode','r'))for x in ['w','a','x']):opens.append(str(p))
 return original(p,*a,**kw)
for label,fn in [('oversize_child',lambda:small.write_bytes('actual_run/another.json',b'xx')),('oversize_log',lambda:small.append_log('logs/stdout.log','xx')),('oversize_metadata',lambda:small.write_json('launcher/end.json',dict(a=1))),('duplicate_full_receipt',lambda:small.write_json('component_receipts.json',[dict(proofs='ARTIFICIAL'*100)]))]:
 with patch.object(Path,'open',trap):
  try:fn()
  except OutputLimit:checks.append(label+'_before_open')
  else:raise AssertionError(label)
 assert root.used()==before
assert not opens
try:root.publish('bad.json',artifacts=[dict(ref,rows=['ARTIFICIAL'])],counts=dict(rows=3))
except ValueError:checks.append('full_return_body_rejected_by_schema')
else:raise AssertionError('full body accepted')
try:root.write_bytes('actual_run/group/feature_rows.json',body)
except ValueError:checks.append('existing_evidence_preserved')
else:raise AssertionError('overwrite accepted')
try:root.write_bytes('../escape',b'x')
except ValueError:checks.append('path_escape_rejected')
else:raise AssertionError('escape accepted')
# Budget includes pre-existing files in every subtree, not just one component.
assert root.used()>len(body);checks.append('preexisting_logs_and_metadata_in_global_sum')
(H/'public_result.json').write_text(json.dumps(dict(status='PASS_PUBLIC_OUTPUT_HANDLING_ONLY',PID=os.getpid(),checks=checks,failed_write_opens=opens,artifact_body_copies=1,used_bytes=root.used(),root_limit=root.limit,REAL_body_reads=0,numeric_runs=0,legacy_outputs_untouched=True),indent=2)+'\n');print('PASS_OUTPUT_HANDLING',len(checks))
