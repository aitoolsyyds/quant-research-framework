"""Original math/check bytecode, bound NS2 input context and Market role only."""
from pathlib import Path
from types import FunctionType
import importlib.util,sys,json
H=Path(__file__).resolve().parent;G=H.parent;I=G/'cross26_ns2_input_candidate_v1';OWN=I/'scopes/2024/bucket_00';TASK='cross26.2024.bucket00.production'
def load(p,n):
 s=importlib.util.spec_from_file_location(n,p);m=importlib.util.module_from_spec(s);sys.modules[n]=m;s.loader.exec_module(m);return m
def sources():
 a=load(I/'adapter.py','_frozen_2024_input_roles');m=load(G/'cross26_remaining_years_preparation_v1/entry.py','_original_cross26_full_entry');return a,m

def input_admission():return load(G/'cross26_2024_expected_execution_v1/recover.py','_frozen_2024_expected_input_admission').input_admission()
def expected_admission():
 a,m=sources();root=G/'cross26_2024_expected_execution_v1/ROOT_EXPECTED_ACCEPTANCE.json';accept=json.loads(root.read_bytes());assert accept['status']=='ROOT2024_INDEPENDENT312_STATE_EXPECTATIONS_AND_NATIVE_CHAIN_ADOPTED_NOT_FACTOR_PASS'and accept['samples']==312 and accept['states']=={'HELD':312}and accept['finite_arithmetic_cases']==0;assert accept['gold']==a.pin(OWN/'GOLD_READY.json')and accept['candidate']==a.pin(OWN/'EXPECTED_CANDIDATE.json')
 d=G/'cross26_2024_expected_execution_v1/native/cross26.2024.bucket00.expected'
 for phase in ['expected','promotion']:
  for kind in ['launch','exit']:assert accept['native'][phase][kind]==a.pin(d/(phase+'.'+kind+'.json'))
 return a.pin(root)

def production_loader(original_loader,adapter,request,calendar):
 def bound(path,name):
  module=original_loader(path,name)
  if Path(path)==adapter.SOURCE/'run.py':module.Market=adapter.market_class(module.Market,request,calendar)
  return module
 return bound

def dispatch(kind,task):
 assert task==TASK;input_admission();expected_admission();a,m=sources();r,b=a.context(OWN);calendar=json.loads(Path(r['input']['calendar']['path']).read_bytes())['calendar'];assert r['endpoint_block']==8 and r['caps']['output_bytes']==256*(1<<20)
 if kind=='compute':
  fn=FunctionType(m.compute.__code__,vars(m)|dict(context=a.context,load=production_loader(m.load,a,r,calendar)),m.compute.__name__,m.compute.__defaults__,m.compute.__closure__);result=fn(OWN)
  with(H/'PRODUCTION_INPUT_ROLE_BINDING.json').open('x')as f:json.dump(dict(status='ORIGINAL_PRODUCTION_MATH_NS2_MARKET_INPUT_ROLE_ONLY',entry=a.pin(G/'cross26_remaining_years_preparation_v1/entry.py'),input_adapter=a.pin(I/'adapter.py'),original_compute_bytecode_unchanged=True,source=a.pin(a.SOURCE/'run.py'),request=a.pin(OWN/'REQUEST.json'),role='Exact two-native pre-common unknown; NS1/post-common original provider;2024no255',result=result,effects=False),f,indent=2)
  return result
 if kind=='check':
  fn=FunctionType(m.check_stream.__code__,vars(m)|dict(context=a.context),m.check_stream.__name__,m.check_stream.__defaults__,m.check_stream.__closure__);return fn(OWN,m.common.pin(H/'native'/TASK/'compute.exit.json'))
 raise ValueError('ORIGINAL_COMPUTE_CHECK_ONLY')
if __name__=='__main__':
 assert len(sys.argv)==3
 print(json.dumps(dispatch(*sys.argv[1:])))
