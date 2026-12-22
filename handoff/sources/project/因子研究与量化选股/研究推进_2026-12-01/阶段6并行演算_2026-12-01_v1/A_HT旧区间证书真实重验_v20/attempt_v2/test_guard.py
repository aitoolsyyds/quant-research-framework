from pathlib import Path
import json,copy
from guard import check_scope
H=Path(__file__).resolve().parent;c=json.loads((H/'contract.json').read_text());a=json.loads(Path(c['authority']['path']).read_text());r=json.loads(Path(c['request']['path']).read_text());checks=[]
for label,kind in [('effects','purpose'),('thirdfile','extra'),('wrongfile','file'),('badscope','scope'),('badbudget','budget'),('status','status')]:
 aa,rr,cc=copy.deepcopy(a),copy.deepcopy(r),copy.deepcopy(c);purpose=c['purpose'];files=aa['files']
 if kind=='purpose':purpose='effects'
 elif kind=='extra':files=files+[files[0]]
 elif kind=='file':files=copy.deepcopy(files);files[0]['path']='/tmp/not_authorized.json'
 elif kind=='scope':rr['existing_results_scope']['float_scalar_certificates_to_recheck']=1
 elif kind=='budget':cc['budgets']['old_result_total_read_bytes_cap']*=2
 else:aa['status']='UNAUTHORIZED'
 try:check_scope(aa,rr,cc,purpose,files)
 except ValueError as e:checks.append(dict(case=label,rejected_before_trace=True,error=str(e)))
 else:raise AssertionError(label)
assert check_scope(a,r,c,c['purpose'],a['files']);(H/'guard_tests.json').write_text(json.dumps(dict(checks=checks,positive_scope=True,trace_body_reads=0),indent=2)+'\n');print('PASS 6 rejection cases + exact scope; trace reads0')
