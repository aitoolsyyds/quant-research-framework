"""Reuse adopted2024 evidence; supervise only original2025 input preparation/QA."""
from pathlib import Path
import json,hashlib,importlib.util,sys,fcntl,os
H=Path(__file__).resolve().parent;G=H.parent;BASE=G/'cross26_ns2_input_candidate_v1';OWN=BASE/'scopes/2025/bucket_00';TASK='cross26.2025.bucket00.input';PY=G.parent.parent/'.venv-qlib/bin/python'
def pin(p):
 p=Path(p).resolve();b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def doc(p):return json.loads(Path(p).read_bytes())
def checked(ref):assert pin(ref['path'])==ref,'PIN_DRIFT:'+ref['path'];return doc(ref['path'])
def load(p,name):
 s=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m
def release():
 for r in doc(H/'RELEASE.json')['pins']:assert pin(r['path'])==r,'RELEASE_DRIFT:'+r['path']
def native(directory,kind,argv,pid=None):
 l=doc(directory/(kind+'.launch.json'));e=doc(directory/(kind+'.exit.json'))
 assert l['argv']==argv and e['source']=='OWN_SUBPROCESS_WAIT' and e['native_exit']==0 and e['reason'] is None and e['pid']==l['pid'] and e['identity']==l['identity'] and l['rss_cap']==1<<30 and e['peak_sampled_rss']<=1<<30,'NATIVE_RECEIPT_MISMATCH'
 if pid is not None:assert e['pid']==pid,'EXACT_ADOPTED_INPUT_OWNER'
 return [pin(directory/(kind+'.launch.json')),pin(directory/(kind+'.exit.json'))]
def reused2024():
 release();a=load(BASE/'adapter.py','_frozen_ns2_adapter_reuse2024');own=BASE/'scopes/2024/bucket_00';a.context(own)
 adoption=doc(BASE/'ROOT_INPUT_ACCEPTANCE.json');assert adoption['status']=='ROOT_REAL2024_FULLARRAY_AND_NS2_SOURCE_ROLE_INPUT_ADOPTED_NOT_FACTOR_PASS'
 qa=doc(own/'INPUT_QA.json');cp=checked(qa['capsule']);checked(qa['source_role_qa']);assert cp['shape']==[3024,503,5] and cp['request']==pin(own/'REQUEST.json')
 refs=[];d=BASE/'native/cross26.2024.bucket00.input'
 for kind,pid in [('prepare',74420),('input_qa',4291)]:refs+=native(d,kind,[str(PY),'-B','-u',str(BASE/'recover.py'),kind,'cross26.2024.bucket00.input'],pid)
 expected=G/'cross26_2024_expected_execution_v1';gold=doc(own/'GOLD_READY.json');checked(gold['independent_launch']);checked(gold['independent_exit']);assert gold['input_capsule']==qa['capsule'] and gold['input_qa']==pin(own/'INPUT_QA.json') and gold['sample_plan']==pin(own/'PRESPECIFIED_SAMPLES.json') and gold['sample_count']==len(gold['values'])==312 and gold['finite_arithmetic_cases']==0
 for k in ['expected','promotion']:
  argv=[str(PY),'-B','-u',str(own/'build_expected.py')] if k=='expected' else [str(PY),'-B','-u',str(expected/'recover.py'),k,'cross26.2024.bucket00.expected']
  refs+=native(expected/'native/cross26.2024.bucket00.expected',k,argv)
 assert doc(expected/'TERMINAL.json')['status']=='INDEPENDENT_EXPECTED_AND_PROMOTION_NATIVE0_WAIT_ROOT_REVIEW_NOT_FACTOR_PASS'
 return dict(status='EXISTING2024_INPUT_EXPECTED_PROMOTION_REUSED_NO_REEXECUTION',input_qa=pin(own/'INPUT_QA.json'),gold=pin(own/'GOLD_READY.json'),root_expected=pin(expected/'ROOT_EXPECTED_ACCEPTANCE.json'),native=refs,oracle_calls=0,prepare_calls=0,factor_calls=0,formal_credit=0)
def preflight():
 release();a=load(BASE/'adapter.py','_frozen_ns2_input_adapter2025');r,b=a.context(OWN);a.role_context();a.sources('2025')
 assert r['scope']['year']=='2025' and r['scope']['bucket']==0 and b['shape']==[2927,501,5] and b['reference_candidate_axis']==21052
 for name in ['shared_market','SOURCE_ROLE_QA.json','INPUT_QA.json','EXPECTED_CANDIDATE.json','GOLD_READY.json','production_output']:assert not(OWN/name).exists(),'PRESERVE_EXISTING2025_OUTPUT:'+name
 assert not(H/'native').exists() and not(H/'TERMINAL.json').exists() and not(H/'TERMINAL_FAILED.json').exists(),'NO_AUTO_RETRY'
 text=(OWN/'build_expected.py').read_text();assert 'CALENDAR_ONLY_ORACLE_ACCESS_FORBIDDEN' in text and 'CALENDAR_ONLY_ORACLE_REFERENCE_FORBIDDEN' in text
 return dict(status='2025_INPUT_ONLY_PREFLIGHT_NOT_REAL_PASS',owner=str(OWN),shape=b['shape'],full_candidate_axis=21052,terminal_role='CALENDAR_ONLY_255_MINUS2_NAN',terminal_quote_reads=0,oracle_calls=0,factor_calls=0,formal_credit=0)
def dispatch(kind,task):
 assert task==TASK and kind in ['prepare','input_qa'],'INPUT_ONLY'
 release();a=load(BASE/'adapter.py','_frozen_ns2_input_adapter2025')
 if kind=='prepare':return a.prepare_inputs(OWN,permit_real=True)
 d=H/'native'/TASK;native(d,'prepare',[str(PY),'-B','-u',str(H/'recover.py'),'prepare',TASK]);return a.verify_prepared(OWN,pin(d/'prepare.launch.json'),pin(d/'prepare.exit.json'))
def run():
 preflight()
 with(H/'supervisor.lock').open('x')as lock:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
  for key in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS','ARROW_NUM_THREADS']:os.environ[key]='2'
  original=load(BASE/'run.py','_frozen_original_input_supervisor');source=original.SOURCE;m=load(source,'_original_phase_supervisor2025');m.HERE=H;exec(compile(original.phase_source(),str(source)+':frozen_oneGiB', 'exec'),vars(m))
  try:
   for k in ['prepare','input_qa']:
    m.phase(TASK,k);native(H/'native'/TASK,k,[str(PY),'-B','-u',str(H/'recover.py'),k,TASK])
  except BaseException as e:
   with(H/'TERMINAL_FAILED.json').open('x')as f:json.dump(dict(status='INPUT_FAILED_PRESERVE_NO_RETRY',error=repr(e)),f,indent=2)
   raise
  with(H/'TERMINAL.json').open('x')as f:json.dump(dict(status='REAL2025_PREFIX_ROLE_ARRAY_QA_NATIVE0_NOT_FACTOR_PASS',input_qa=pin(OWN/'INPUT_QA.json'),formal_credit=0,effects=False),f,indent=2)
if __name__=='__main__':
 assert sys.argv[1:] in [['reuse2024'],['preflight2025'],['run2025']]
 print(json.dumps(reused2024() if sys.argv[1]=='reuse2024' else preflight() if sys.argv[1]=='preflight2025' else run(),ensure_ascii=False))
