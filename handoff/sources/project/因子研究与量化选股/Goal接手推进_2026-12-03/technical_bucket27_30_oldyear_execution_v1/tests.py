from pathlib import Path
import json
import generic as g
HERE=g.HERE
p=json.loads((HERE/'PLAN.json').read_bytes());assert len(p['scopes'])==28 and sum(r['keys']for r in p['scopes'])==86742000
assert {(r['bucket'],r['year'])for r in p['scopes']}=={(b,str(y))for b in[27,30]for y in range(2010,2024)}
checks=[]
for item in p['scopes']:
 own=Path(item['write_path']);scope=g.verify_binding(own);original=json.loads(g.checked(scope['old_inventory_scope']));fixed=json.loads(g.checked(original['prespecified']));bound=json.loads((own/'PRESPECIFIED_READY.json').read_bytes())
 assert bound['samples']==fixed['samples']and bound['target_sha256']==fixed['target_sha256']and bound['sample_cases']==fixed['sample_cases']
 for name in['QUOTE_READ_STARTED.json','EXPECTED_READY.json','PRODUCTION_RELEASE.json','native','runs']:assert not(own/name).exists(),name
 checks.append(dict(bucket=item['bucket'],year=item['year'],samples_unchanged=True,real_execution_absent=True))
for b,y in[(27,'2024'),(27,'2025'),(30,'2024'),(30,'2025'),(8,'2010'),(0,'2010')]:
 try:g.bind(b,y)
 except ValueError as e:assert str(e)=='SCOPE_NOT_IN_ADOPTED_28_OLDYEAR_PLAN'
 else:raise AssertionError('out-of-plan admitted')
with(HERE/'TEST_RESULTS.json').open('x')as f:json.dump(dict(status='ALL28_BINDINGS_FIXED_SAMPLES_AND6_EXCLUSION_CASES_PASSED',scopes=checks,rejections=6,quote_reads=0,oracle_calls=0,production_calls=0,formal_increment=0),f,ensure_ascii=False,indent=2)
print('28 binding/sample checks and6 out-of-plan rejection cases passed')
