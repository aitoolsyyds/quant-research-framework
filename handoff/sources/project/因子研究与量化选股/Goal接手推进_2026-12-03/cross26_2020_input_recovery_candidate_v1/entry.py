"""Original2020 metadata retained; only new output addresses, no math/quality changes."""
from pathlib import Path
import ast,importlib.util,json,sys
H=Path(__file__).resolve().parent;G=H.parent;Q=G/'cross26_2013_2023_input_queue_candidate_v1';OWN=G/'cross26_remaining_years_preparation_v1/2020/bucket_00';TASK='cross26.2020.bucket00.input.recovery';SHARED=H/'shared_market'
def load(p,n):
 s=importlib.util.spec_from_file_location(n,p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m
E=load(Q/'entry.py','_original2020_input_metadata_only');pin,checked,need=E.pin,E.checked,E.need
M=E.load(E.P/'entry.py','_original2020_native_input_functions')
def doc(p):return json.loads(Path(p).read_text())
def verify():
 for r in doc(H/'RELEASE.json')['pins']:checked(r)
 r,b=E.verify_metadata('2020');binding=doc(H/'ORIGINAL_FAILURE_BINDING.json');l=doc(binding['metadata_launch']['path']);e=doc(binding['metadata_exit']['path']);need(e['native_exit']==0 and e['source']=='OWN_SUBPROCESS_WAIT' and e['pid']==l['pid']==61713 and e['identity']==l['identity'] and l['argv'][-2:]==['metadata','cross26.2020.bucket00.input'],'REAL_ORIGINAL_METADATA_NATIVE0_NOT_NEW_PHASE')
 need(doc(binding['failed_prepare_exit']['path'])['native_exit']==1 and not(OWN/'shared_market/INPUT_READY.json').exists() and not(OWN/'INPUT_QA.json').exists(),'OLD_PARTIAL_NOT_ACCEPTED_OR_OVERWRITTEN')
 for item in binding['old_partial_stats']:
  p=Path(item['path']);s=p.stat();need(s.st_size==item['bytes'] and s.st_mtime_ns==item['mtime_ns'] and s.st_ino==item['inode'],'OLD_PARTIAL_PRESERVED')
 return r,b

def functions():
 raw=Path(M.__file__).read_text();ns=vars(M)|dict(RECOVERY_SHARED=SHARED,RECOVERY_QA=H/'INPUT_QA.json');edits=[]
 for name,changes in [('prepare_inputs',[("out=own/'shared_market'",'out=RECOVERY_SHARED')]),('verify_prepared',[("own/'shared_market/INPUT_READY.json'","RECOVERY_SHARED/'INPUT_READY.json'"),("own/'INPUT_QA.json'",'RECOVERY_QA')])]:
  f=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef)and n.name==name);src=ast.get_source_segment(raw,f)
  for old,new in changes:need(src.count(old)==1,'EXACT_RECOVERY_OUTPUT_ADDRESS_SITE');src=src.replace(old,new);edits.append((name,old,new))
  exec(compile(src,str(M.__file__)+':new_output_address_only','exec'),ns)
 return ns,edits

def preflight():
 r,b=verify();functions();need(not SHARED.exists() and not(H/'native').exists() and not(H/'INPUT_QA.json').exists(),'FRESH_ISOLATED_RECOVERY_OUTPUT_NO_RETRY');return dict(status='2020_ORIGINAL_METADATA_NATIVE_REUSED_NEW_OUTPUT_PLAN_NOT_INPUT_PASS',shape=b['shape'],candidate_axis=b['reference_candidate_axis'],new_prepare_calls=0,old_partial_reused=False,formal_credit=0)

def dispatch(k,t):
 need(t==TASK and k in ['prepare','input_qa'],'RECOVERY_INPUT_ONLY_NO_METADATA_OR_FACTOR');verify();ns,_=functions()
 if k=='prepare':return ns['prepare_inputs'](OWN,permit_real=True)
 d=H/'native'/TASK;return ns['verify_prepared'](OWN,pin(d/'prepare.launch.json'),pin(d/'prepare.exit.json'))
