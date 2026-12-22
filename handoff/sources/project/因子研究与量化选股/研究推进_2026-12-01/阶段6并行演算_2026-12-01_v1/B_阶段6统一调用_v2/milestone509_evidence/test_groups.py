"""Exercise every currently implemented group against accepted REAL output artifacts."""
from pathlib import Path
from dataclasses import asdict
from decimal import Decimal,localcontext
import json,time,hashlib
from api import Registry,calculate_batch
H=Path(__file__).resolve().parent
def assert_exact_keys(expected_keys,actual_keys):
 assert len(set(expected_keys))==len(expected_keys),'DUPLICATE_EXPECTED_KEYS'
 assert len(set(actual_keys))==len(actual_keys),'DUPLICATE_ACTUAL_KEYS'
 assert set(expected_keys)==set(actual_keys),('EXACT_KEYSET_MISMATCH',len(expected_keys),len(actual_keys))
def main():
 registry=Registry();capabilities={};outputs=[];receipts=[];errors=[];start=time.monotonic()
 for group,g in registry.data['groups'].items():
  calls=[]
  for sid,record in registry.data['records'].items():
   for route in record['routes']:
    if route['group']==group:
     calls.append(registry.call(sid,source_version=record['source_version'],project_version=route['project_version'],input_basis=route['input_basis'],parameters=route['parameters'],variant_key=route.get('variant_key')))
  try:
   actual,trace=calculate_batch(calls,registry=registry);folder=Path(g['folder']);finance=g['kind']=='finance'
   expected=__import__('pyarrow.parquet',fromlist=['read_table']).read_table(g['expected_output']['path']).to_pylist()if g['kind']=='cross037'else json.loads((folder/('raw_values.json'if finance else'raw_results.json')).read_text())
   contract=json.loads(Path(g['contract']['path']).read_text())
   selected={call['source_id']:call for call in calls}
   assert len(selected)==len(calls),'DUPLICATE_SOURCE_CASE_IN_GROUP'
   expected=[e for e in expected if e['source_id']in selected]
   period='202012'if g['kind']=='cross037'else contract.get('period',contract.get('endpoint','')[:7].replace('-',''))
   def expected_key(e):
    call=selected[e['source_id']]
    if finance:
     assert e['project_definition_version']==call['project_version']
     assert e['component_id']==call['parameters']['component']
    return(e['source_id'],e['security_id']if finance else'SHARADAR:'+str(e['native_security_id']),str(e.get('period_id',period)).replace('-','')[:6],call['project_version'],hashlib.sha256(__import__('api').canonical(call['parameters']).encode()).hexdigest())
   def actual_key(r):return(r.source_id,r.security_id,r.period_id,r.project_definition_version,r.parameter_hash)
   expected_keys=[expected_key(e)for e in expected];actual_keys=[actual_key(r)for r in actual]
   assert_exact_keys(expected_keys,actual_keys)
   bykey=dict(zip(expected_keys,expected))
   for r in actual:
    e=bykey[actual_key(r)];v=e['raw_value']if finance else e['raw'];state=e['value_status']if finance or g['kind']=='cross037'else e['status']
    assert r.value_status==state,(r.source_id,r.security_id,r.value_status,state)
    assert (r.raw_value is None)==(v is None),(r.source_id,'NULL')
    if v is not None:
     with localcontext()as ctx:
      ctx.prec=100;a=Decimal(str(r.raw_value));b=Decimal(str(v));tol=max(Decimal(1),abs(b))*Decimal('1e-58')if finance else Decimal('1e-12')+Decimal('1e-10')*abs(b);assert abs(a-b)<=tol,(r.source_id,a,b)
    clock=e['latest_input_available_at']if finance else e.get('max_dependency_assumed_available')
    if clock is not None:
     from datetime import datetime
     assert datetime.fromisoformat(r.latest_input_available_at)==datetime.fromisoformat(clock),(r.source_id,'CLOCK')
   for r in actual:
    assert r.input_manifest_hash==g['input_manifest_binding']['sha256']
    if r.source_id=='JKP-EXT251:cash_conversion':assert r.unit_basis.startswith('days;')
   capabilities[group]=dict(status='PASS',source_ids=sorted({x.source_id for x in actual}),calls=len(calls),rows=len(actual),expected_rows=len(expected),exact_keyset_equal=True,keys_unique=True,case_boundary=dict(period=period,source_ids=sorted(selected)),guards=sum(len(t['guards'])for t in trace),reads=sum(len(t['reads'])for t in trace),input_manifest_sha256=g['input_manifest_binding']['sha256'],worker_sha256=hashlib.sha256((H/'worker.py').read_bytes()).hexdigest(),api_sha256=hashlib.sha256((H/'api.py').read_bytes()).hexdigest())
   outputs += [asdict(x)for x in actual];receipts+=trace
  except Exception as e:errors.append(dict(group=group,error=repr(e)));capabilities[group]=dict(status='FAILED',error=repr(e))
  print(group,capabilities[group]['status'],flush=True)
 (H/'capabilities.json').write_text(json.dumps(capabilities,ensure_ascii=False,indent=2)+'\n')
 (H/'real_call_outputs.json').write_text(json.dumps(outputs,ensure_ascii=False,indent=2,default=str)+'\n')
 (H/'real_call_receipts.json').write_text(json.dumps(receipts,ensure_ascii=False,indent=2)+'\n')
 (H/'group_test_result.json').write_text(json.dumps(dict(status='PASS'if not errors else'ISSUES',groups=len(capabilities),passed=sum(c['status']=='PASS'for c in capabilities.values()),source_ids_executed=len({x['source_id']for x in outputs}),rows=len(outputs),errors=errors,seconds=time.monotonic()-start),ensure_ascii=False,indent=2)+'\n')
if __name__=='__main__':
 main()
 if json.loads((H/'group_test_result.json').read_text())['status']!='PASS':raise SystemExit(2)
