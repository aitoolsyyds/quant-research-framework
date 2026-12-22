"""Original failed-native permission/imports plus scalar observer transparency; no factor."""
import ast,sys,json,types,dis,builtins,inspect
from month26_context import *

def main():
 p,node=metadata();failure_proof();assembled();assert node['mode']=='checkpoint'and node['attempt']==2 and node['retained_keys']==3538
 original=checked(p['original_entry']).read_text();tree=ast.parse(original);stop=next(i for i,n in enumerate(tree.body)if isinstance(n,ast.Assign)and any(isinstance(t,ast.Tuple)and [getattr(x,'id',None)for x in t.elts]==['phase','scope']for t in n.targets));prefix=ast.Module(body=tree.body[:stop],type_ignores=[]);ast.fix_missing_locations(prefix);ns=dict(__file__=str(H/'entry.py'),__name__='_only_original_imports');exec(compile(prefix,str(p['original_entry']['path'])+':imports_only','exec'),ns)
 assert Path(sys.modules['common'].__file__).resolve()==PIPE/'month61_first_batch_adoption_v1/common.py'and hasattr(sys.modules['common'],'ADOPTION_PATH')
 checkpoint=load(PIPE/'runtime_multifamily_v1/checkpoint_v1/checkpoint.py','_actual_original_prior_permission');stamp=doc(OLD/'runs'/ID/'producer_attempts/001/started.json');env=dict(directory=STATE/'attempts'/ID/'compute-002');proof=checkpoint.prior_native(env,stamp,for_check=False);assert len(proof)==3 and any(Path(x['path']).name=='exit.json'for x in proof)
 try:checkpoint.prior_native(env,stamp,for_check=True)
 except ValueError:pass
 else:raise AssertionError('FAILED_NATIVE_CANNOT_BECOME_FINAL_CHECK_SUCCESS')
 supervisor=load(PIPE/'tech265_capacity_native_run_v1/run_once.py','_actual_original_supervisor');assert len(inspect.signature(supervisor.phase).parameters)==4 and callable(supervisor.stop)
 # Test observation only, no market engine. Same yielded object and exception; no copied rows.
 observation=load(H/'observation.py','_scalar_observation_fixture');fixture=H/'fixture';fixture.mkdir();token={'ARTIFICIAL':'same object'};events=[]
 class Engine:
  def calculate(self,*args):events.append(args);yield token
 class Codec:
  def pack(self,*args,**kw):return list(args[2])
 def factory(*args,**kw):return Engine()
 def write(*args,**kw):return token
 runner=types.SimpleNamespace(calculation_engine=factory,LocalCodec=Codec,write_table=write);observation.install(runner,fixture/'STAGES.jsonl');args=(77,[1],[],{}, {},[1,2],'identity');rows=list(runner.calculation_engine().calculate(*args));assert rows==[token]and rows[0]is token and events==[args]
 progress={'part':'ARTIFICIAL'};result=runner.LocalCodec().pack(None,None,iter([token]),None,None,progress);assert result[0]is token
 class Table:
  nbytes=9
  def __len__(self):return 1
 assert runner.write_table(None,None,'ARTIFICIAL',Table(),Path('ARTIFICIAL'),{})is token
 stages=doc if False else [json.loads(x)for x in(fixture/'STAGES.jsonl').read_text().splitlines()];assert [x['stage']for x in stages]==['NATIVE_GENERATION_ENTER','NATIVE_GENERATION_EXIT_AFTER_ORIGINAL_GC','CODEC_PACK_ENTER','CODEC_PACK_EXIT','CODEC_TABLE_WRITE_ENTER','CODEC_TABLE_WRITE_EXIT']
 result=dict(status='PASS_ORIGINAL_FAILED_NATIVE_CHECKPOINT_PERMISSION_IMPORTS_SCALAR_OBSERVER',retained_keys=3538,new_keys=25559,target_keys=29097,retained_parts=2,new_parts=15,original_prior_resume_permitted=True,failed_native_for_final_check_rejected=True,actual_original_imports=True,original_supervisor_interface=True,observer_yield_identity_and_arguments_preserved=True,scalar_stages_durable=True,original_gc_code_unchanged=True,real_formula_calls=0,new_native_started=False)
 save(H/'TEST_RESULT.json',result);print(json.dumps(result))
if __name__=='__main__':main()
