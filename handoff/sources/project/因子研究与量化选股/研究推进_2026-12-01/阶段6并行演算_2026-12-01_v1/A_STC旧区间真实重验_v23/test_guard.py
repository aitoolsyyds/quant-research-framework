from pathlib import Path
import json,copy
from guard import check_scope
h=Path(__file__).resolve().parent;c=json.loads((h/'contract.json').read_text());a=json.loads(Path(c['authority']['path']).read_text());r=json.loads(Path(a['request']['path']).read_text());out=[]
for label in ['effects','secondfile','wrongpath','wrongsource','budget','status']:
 aa,rr=copy.deepcopy(a),copy.deepcopy(r);purpose=c['purpose'];payloads=aa['payloads']
 if label=='effects':purpose='effects'
 elif label=='secondfile':payloads=payloads+payloads
 elif label=='wrongpath':payloads=copy.deepcopy(payloads);payloads[0]['path']='/tmp/other.json'
 elif label=='wrongsource':aa['source_id']='TALIB::SMA'
 elif label=='budget':aa['budgets']['payload_bytes_cap']*=2
 else:aa['status']='UNAUTHORIZED'
 try:check_scope(aa,rr,purpose,payloads)
 except ValueError as e:out.append(dict(case=label,rejected_before_payload=True,error=str(e)))
 else:raise AssertionError(label)
assert check_scope(a,r,c['purpose'],a['payloads']);(h/'guard_tests.json').write_text(json.dumps(dict(negative_cases=out,positive_exact_scope=True,payload_reads=0),indent=2)+'\n');print('PASS6negatives+exactscope,0payload')
