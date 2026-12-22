from pathlib import Path
import json,hashlib,gzip,collections
HERE=Path(__file__).resolve().parent;BASE=HERE.parent

def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def doc(p):return json.loads(p.read_bytes())
release=doc(HERE/'RELEASE.json')
for r in release['pins']:assert pin(Path(r['path']))==r
receipt=doc(HERE/'CHECK_RECEIPT.json');assert receipt['keys']==1958708 and receipt['samples']==9216 and receipt['finite_arithmetic_cases']==0 and receipt['whole_scope_finite_formula_validation'] is False;native=[]
for phase in ['expected','compute','check']:
 a=HERE/'native/monthly4.full2010-2025'/(phase+'.launch.json');b=a.with_name(phase+'.exit.json');l=doc(a);e=doc(b);assert e['native_exit']==0 and e['reason'] is None and e['pid']==l['pid'] and e['identity']==l['identity'];assert l['argv']==['/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python','-B','-u',str(HERE/'recover.py'),phase,'monthly4.full2010-2025'];assert e['peak_sampled_rss']<=l['rss_cap'];native.extend([pin(a),pin(b)])
made=doc(HERE/'output/RESULT_READY.json');assert len(made['parts'])==192 and made['keys']==1958708 and made['qcut_calls']==made['formula_calls']==0;assert pin(Path(made['independent_expected']['path']))==made['independent_expected'];assert pin(Path(made['node_proofs']['path']))==made['node_proofs'];sources={r['source_id']:r for r in doc(BASE/'other4_monthly_preparation_v1/SOURCES.json')['records']};count=0;schema=None;total=collections.Counter();parts=[]
for part in made['parts']:
 ref=part['pin'];assert pin(Path(ref['path']))==ref;rows=0
 for line in gzip.decompress(Path(ref['path']).read_bytes()).splitlines():
  r=json.loads(line)
  if schema is None:schema=set(r)
  assert set(r)==schema;s=sources[r['source_id']];assert r['raw_kind']==s['raw_kind_contract'];assert r['component']==s['emitted_components'][0];assert r['value'] is r['raw'] is None and r['state']=='HELD';assert r['node_proof']==part['month']==r['period'];assert r['computation_path']=='FROZEN_COMPLETE_POOL_PRECONDITION_HOLD';assert r['reference_census']['unknown']>0;total[r['source_id']]+=1;rows+=1
 assert rows==part['keys'];count+=rows;parts.append(ref)
assert count==1958708 and len(total)==4 and set(total.values())=={489677}
report=dict(status='REAL_D53_CONTEXT_ALL192_MONTHLY4_STATE_OUTPUTS_AND9216_STATE_CASES_ACCEPTED',context_version=made['context_version'],months=192,keys=count,samples=9216,finite_arithmetic_cases=0,states={'HELD':count},source_counts=dict(total),source_specs=pin(BASE/'other4_monthly_preparation_v1/SOURCES.json'),native=native,partitions=parts,result=pin(HERE/'output/RESULT_READY.json'),receipt=pin(HERE/'CHECK_RECEIPT.json'),expected=made['independent_expected'],input_scope=pin(BASE/'other4_monthly_preparation_v1/SCOPE_READY.json'),full_shared_input=pin(BASE/'other4_monthly_full_input_collection_v1/FINAL_INPUT_ACCEPTANCE.json'),open_context_difference=pin(HERE/'OPEN_CONTEXT_DIFFERENCE.json'),qcut_calls=0,factor_formula_calls=0,formula_numerical_validation_complete=False,usable_factor_definitions_certified=0,all_keys_independent_arithmetic=False,efficacy_authorized=False,effects=False)
with (HERE/'ROOT_STATE_ACCEPTANCE.json').open('x') as f:json.dump(report,f,ensure_ascii=False,indent=2);f.write('\n')
print(json.dumps(dict(keys=count,samples=9216,state='HELD',finite_arithmetic_cases=0,actual_schema_fields=len(schema))))
