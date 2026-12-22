"""Original supervisor.phase, exact RSS cap edit; prepare then input QA only."""
from pathlib import Path
import ast,json,hashlib,importlib.util,sys,os,fcntl
H=Path(__file__).resolve().parent;G=H.parent;SOURCE=G/'fiscal_partial_recovery/supervise.py';TASK='cross26.2011.bucket00.input'
def pin(p):
 p=Path(p).resolve();b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def phase_source():
 raw=SOURCE.read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef)and n.name=='phase');code=ast.get_source_segment(raw,node);old="cap=(3 if kind=='compute' else 2)*(1<<30)";assert code.count(old)==1,'ONE_ORIGINAL_RSS_SITE';return code.replace(old,'cap=1<<30')
def preflight():
 for r in json.loads((H/'RELEASE.json').read_bytes())['pins']:assert pin(r['path'])==r,'PIN_DRIFT:'+r['path']
 import recover
 m=recover.module();r,b=m.context(recover.OWN);calendar=m.common.doc(r['input']['calendar'])['calendar'];dates=[x['period_id']for x in calendar];first=dates.index(r['scope']['first']);slots=max(x['full_slots']for x in r['sources']);assert first==250 and slots==251 and first+1>=slots,'DECLARED_MAX_FULL_WINDOW_PREFIX';assert len(calendar)==503 and calendar[-1]['period_id']=='2012-01-03'and calendar[-1]['input_ready_at']=='2012-01-04T21:00:00+00:00';assert b['shape']==[2610,503,5]and b['reference_candidate_axis']==21052 and len(b['reference_qualification_inputs'])==2
 ns,changes=m.preparation_functions();assert len(changes)==3;compile(phase_source(),str(SOURCE)+':oneGiB','exec')
 assert not any((recover.OWN/x).exists()for x in ['shared_market','INPUT_QA.json','EXPECTED_CANDIDATE.json','GOLD_READY.json','production_output']),'FRESH_INPUT_ONLY_PRESERVE_EXISTING';assert not(H/'native').exists(),'NO_AUTO_RETRY'
 return dict(status='INPUT_WRAPPER_PREFLIGHT_NOT_REAL_INPUT_PASS',phases=['prepare','input_qa'],scope=r['scope'],shape=b['shape'],reference_nodes=261,max_declared_full_slots=slots,pre_output_sessions=first,calendar_first=dates[0],calendar_last=dates[-1],last_ready=calendar[-1]['input_ready_at'],rss_bytes=1<<30,threads=2,real_quote_reads=0,formal_increment=0,effects=False)
def main():
 result=preflight()
 if sys.argv[1:]==['preflight']:print(json.dumps(result));return
 assert sys.argv[1:]==['run'],'EXPLICIT_ROOT_RUN_REQUIRED'
 with(H/'supervisor.lock').open('x')as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB)
  for k in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS','ARROW_NUM_THREADS']:os.environ[k]='2'
  s=importlib.util.spec_from_file_location('_original_cross2011_input_phase',SOURCE);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);m.HERE=H;exec(compile(phase_source(),str(SOURCE)+':oneGiB','exec'),vars(m))
  try:
   for kind in ['prepare','input_qa']:m.phase(TASK,kind)
  except BaseException as exc:
   with(H/'TERMINAL_FAILED.json').open('x')as f:json.dump(dict(status='INPUT_PHASE_FAILED_PRESERVE_NO_RETRY',error_type=type(exc).__name__,error=str(exc),effects=False),f,indent=2)
   raise
  with(H/'TERMINAL.json').open('x')as f:json.dump(dict(status='REAL_PREPARE_AND_ARRAY_QA_NATIVE0_WAIT_ROOT_ADOPTION_NOT_FACTOR_PASS',formal_increment=0,effects=False),f,indent=2)
if __name__=='__main__':main()
