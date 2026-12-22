"""Reuse original2024 promotion logic with exact2025 adopted input evidence."""
from pathlib import Path
from types import FunctionType
import importlib.util,json,sys
H=Path(__file__).resolve().parent;G=H.parent;INPUT=G/'cross26_ns2_input_candidate_v1';OWN=INPUT/'scopes/2025/bucket_00';TASK='cross26.2025.bucket00.expected';BRIDGE=G/'cross26_2024_2025_input_bridge_candidate_v1'
def load(p,n):
 s=importlib.util.spec_from_file_location(n,p);m=importlib.util.module_from_spec(s);sys.modules[n]=m;s.loader.exec_module(m);return m
old=load(G/'cross26_2024_expected_execution_v1/recover.py','_frozen2024_expected_logic2025');sources=old.sources

def input_admission(required=True):
 a,m=sources();r,b=a.context(OWN);root_path=BRIDGE/'ROOT_INPUT2025_ACCEPTANCE.json'
 assert root_path.exists(),'WAIT_ROOT2025_INPUT_ADOPTION'
 root=json.loads(root_path.read_bytes());qa_path=OWN/'INPUT_QA.json';qa=json.loads(qa_path.read_bytes());cpref=a.pin(OWN/'shared_market/INPUT_READY.json');cp=json.loads(Path(cpref['path']).read_bytes());role=json.loads((OWN/'SOURCE_ROLE_QA.json').read_bytes())
 assert root['status']=='ROOT_REAL2025_NS2_AND_CALENDAR_ONLY_FULLARRAY_INPUT_ADOPTED_NOT_FACTOR' and root['shape']==[2927,501,5] and root['reference_axis']==21052 and root['terminal_calendar_state']==255 and root['terminal_ordinal']==-2 and root['all3_arrays_rehashed']is True and root['terminal_market_consumption_verified']is False and root['factor_keys']==0
 assert root['input_qa']==a.pin(qa_path) and root['capsule']==cpref and root['source_role_qa']==a.pin(OWN/'SOURCE_ROLE_QA.json')
 bridge=load(BRIDGE/'bridge.py','_frozen2025_input_native_checks');evidence=[];d=BRIDGE/'native/cross26.2025.bucket00.input'
 for k,pid in [('prepare',17897),('input_qa',43054)]:
  argv=[str(bridge.PY),'-B','-u',str(BRIDGE/'recover.py'),k,'cross26.2025.bucket00.input'];refs=bridge.native(d,k,argv,pid);assert root['native'][k]==refs;evidence+=refs
 assert qa['capsule']==cpref and qa['source_role_qa']==root['source_role_qa'] and qa['prepare_launch']==a.pin(d/'prepare.launch.json') and qa['prepare_exit']==a.pin(d/'prepare.exit.json') and cp['request']==a.pin(OWN/'REQUEST.json') and cp['model']==r['input'] and cp['shape']==b['shape']==[2927,501,5] and cp['native_columns']==b['native_columns'] and b['reference_candidate_axis']==21052
 assert role['capsule']==cpref and role['request']==cp['request'] and role['source_binding']==a.pin(INPUT/'SOURCE_BINDING.json') and {x['native']:x['rows']for x in role['witnesses']}=={641563:411,641950:367}
 assert json.loads((BRIDGE/'TERMINAL.json').read_bytes())['status']=='REAL2025_PREFIX_ROLE_ARRAY_QA_NATIVE0_NOT_FACTOR_PASS'
 evidence += [a.pin(root_path),a.pin(qa_path),cpref,a.pin(OWN/'SOURCE_ROLE_QA.json'),a.pin(BRIDGE/'TERMINAL.json')]
 return dict(status='ACTUAL2025_ADOPTED_NS2_CALENDAR_ONLY_INPUT_CLOSED_NOT_FACTOR_PASS',admitted=True,evidence=evidence)
# Exact reviewed promotion wrapper bytecode; its underlying original promote_expected also unchanged.
promotion=FunctionType(old.promotion.__code__,vars(old)|dict(H=H,OWN=OWN,TASK=TASK,input_admission=input_admission),old.promotion.__name__,old.promotion.__defaults__,old.promotion.__closure__)
if __name__=='__main__':
 assert sys.argv[1:]==['promotion',TASK],'PROMOTION_ONLY_NO_FACTOR';print(json.dumps(promotion(TASK)))
