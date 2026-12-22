"""Bound original promotion, changed input context only. No production dispatcher."""
from pathlib import Path
from types import FunctionType
import importlib.util,json,sys
H=Path(__file__).resolve().parent;G=H.parent;INPUT=G/'cross26_ns2_input_candidate_v1';OWN=INPUT/'scopes/2024/bucket_00';TASK='cross26.2024.bucket00.expected'
def load(p,n):
 s=importlib.util.spec_from_file_location(n,p);m=importlib.util.module_from_spec(s);sys.modules[n]=m;s.loader.exec_module(m);return m
def sources():
 adapter=load(INPUT/'adapter.py','_frozen_cross26_ns2_input_context');original=load(G/'cross26_remaining_years_preparation_v1/entry.py','_original_cross26_expected_promotion');return adapter,original

def input_admission(required=True):
 a,m=sources();r,b=a.context(OWN);qa_path=OWN/'INPUT_QA.json';input_term=INPUT/'TERMINAL.json';d=INPUT/'native/cross26.2024.bucket00.input'
 if not all(p.exists()for p in [qa_path,input_term,d/'prepare.exit.json',d/'input_qa.exit.json']):
  if required:raise ValueError('WAIT_REAL_NS2_INPUT_PREPARE_AND_QA_NATIVE0')
  return dict(status='WAIT_REAL_NS2_INPUT_PREPARE_AND_QA_NATIVE0',admitted=False)
 evidence=[]
 for kind in ['prepare','input_qa']:
  lp=d/(kind+'.launch.json');ep=d/(kind+'.exit.json');l=json.loads(lp.read_bytes());e=json.loads(ep.read_bytes());assert e['source']=='OWN_SUBPROCESS_WAIT'and e['native_exit']==0 and e['reason']is None and e['pid']==l['pid']and e['identity']==l['identity']and e['peak_sampled_rss']<=l['rss_cap']==1<<30;assert l['argv']==['/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python','-B','-u',str(INPUT/'recover.py'),kind,'cross26.2024.bucket00.input'];evidence.extend([a.pin(lp),a.pin(ep)])
 qa=json.loads(qa_path.read_bytes());cpref=a.pin(OWN/'shared_market/INPUT_READY.json');cp=json.loads(Path(cpref['path']).read_bytes());role=json.loads((OWN/'SOURCE_ROLE_QA.json').read_bytes());assert qa['status']=='REAL_CROSS26_NS2_INPUT_BINDING_FULLARRAY_ROLE_QA_NOT_FACTOR_PASS'and qa['capsule']==cpref and qa['source_role_qa']==a.pin(OWN/'SOURCE_ROLE_QA.json')and qa['prepare_launch']==a.pin(d/'prepare.launch.json')and qa['prepare_exit']==a.pin(d/'prepare.exit.json');assert cp['request']==a.pin(OWN/'REQUEST.json')and cp['model']==r['input']and cp['shape']==b['shape']and cp['native_columns']==b['native_columns'];assert role['capsule']==cpref and role['request']==cp['request']and role['source_binding']==a.pin(INPUT/'SOURCE_BINDING.json');assert {x['native']:x['rows']for x in role['witnesses']}=={641563:162,641950:118};assert json.loads(input_term.read_bytes())['status']=='REAL_PREPARE_AND_ARRAY_QA_NATIVE0_WAIT_ROOT_ADOPTION_NOT_FACTOR_PASS'
 root_path=INPUT/'ROOT_INPUT_ACCEPTANCE.json';root=json.loads(root_path.read_bytes());assert root['status']=='ROOT_REAL2024_FULLARRAY_AND_NS2_SOURCE_ROLE_INPUT_ADOPTED_NOT_FACTOR_PASS'and root['shape']==[3024,503,5]and root['read_ledger_containers']==len(cp['read_ledger'])==733 and root['ns2_actual_carrier_rows']=={'641563':162,'641950':118}and root['mathematical_asof_rows']=={'641563':161,'641950':117};assert root['input_qa']==a.pin(qa_path)and root['capsule']==cpref and root['source_role_qa']==a.pin(OWN/'SOURCE_ROLE_QA.json')
 for phase in ['prepare','input_qa']:
  for kind in ['launch','exit']:assert root['native'][phase][kind]==a.pin(d/(phase+'.'+kind+'.json'))
 evidence.extend([a.pin(root_path),a.pin(qa_path),cpref,a.pin(OWN/'SOURCE_ROLE_QA.json'),a.pin(input_term)]);return dict(status='ACTUAL_NS2_INPUT_NATIVE_AND_ARRAY_QA_CLOSED_NOT_FACTOR_PASS',admitted=True,evidence=evidence)

def promotion(task):
 assert task==TASK;input_admission();a,m=sources();d=H/'native'/TASK
 # Exact original promotion bytecode/logic, only ctx binding supplied by frozen NS2 input adapter.
 fn=FunctionType(m.promote_expected.__code__,vars(m)|{'context':a.context},m.promote_expected.__name__,m.promote_expected.__defaults__,m.promote_expected.__closure__)
 result=fn(OWN,m.common.pin(d/'expected.launch.json'),m.common.pin(d/'expected.exit.json'))
 with(H/'PROMOTION_CONTEXT_BINDING.json').open('x')as f:json.dump(dict(status='ORIGINAL_PROMOTION_CONTEXT_ONLY_BINDING',original_entry=a.pin(G/'cross26_remaining_years_preparation_v1/entry.py'),input_adapter=a.pin(INPUT/'adapter.py'),original_promotion_bytecode_unchanged=True,math_changed=False,input_admission=input_admission(),gold=result,effects=False),f,indent=2)
 return result
if __name__=='__main__':
 assert sys.argv[1:]==['promotion',TASK],'PROMOTION_ONLY_NO_PREPARE_OR_PRODUCTION'
 print(json.dumps(promotion(TASK)))
