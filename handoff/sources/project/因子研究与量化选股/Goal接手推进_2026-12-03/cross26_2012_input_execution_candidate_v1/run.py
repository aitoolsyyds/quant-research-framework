"""Original2011input supervisor function; metadata now, original real input only after ROOT run."""
from pathlib import Path
import importlib.util,json,sys,fcntl,os
H=Path(__file__).absolute().parent;G=H.parent;P=G/'cross26_remaining_years_preparation_v1';OWN=P/'2012/bucket_00';TASK='cross26.2012.bucket00.input'

def module(path,name):
 spec=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m);return m

def source_release():
 from hashlib import sha256
 for ref in json.loads((H/'CODE_RELEASE.json').read_text())['pins']:
  b=Path(ref['path']).read_bytes();assert len(b)==ref['bytes'] and sha256(b).hexdigest()==ref['sha256'],'SOURCE_PIN_DRIFT'

def metadata_preflight():
 source_release();year=next(y for y in json.loads((P/'YEAR_GEOMETRY.json').read_text())['years']if y['year']=='2012')
 assert year['gaps']==[] and year['candidate_axis']==21052 and year['shape']==[2507,501,5] and year['derived_budget_formula_bytes']==154771339 and year['input_last']=='2013-01-02' and year['last_input_ready_at']=='2013-01-03T21:00:00+00:00','EXACT_ORIGINAL_YEAR_GEOMETRY'
 return year

def input_preflight():
 year=metadata_preflight();m=module(P/'entry.py','_original2012_input_context');r,b=m.context(OWN);calendar=m.common.doc(r['input']['calendar'])['calendar'];dates=[x['period_id']for x in calendar]
 assert b['shape']==year['shape'] and b['reference_candidate_axis']==21052 and b['all64_outputs_in_carrier'] is True and b['namespace2_required'] is False and len(b['reference_qualification_inputs'])==2
 assert dates[0]==year['input_first'] and dates[-1]==year['input_last'] and len(dates)==501 and calendar[-1]['input_ready_at']==year['last_input_ready_at'] and dates.index(r['scope']['first'])==250 and max(s['full_slots']for s in r['sources'])==251
 assert r['caps']['rss_bytes']==1<<30 and r['caps']['threads']==2 and r['caps']['output_bytes']==256<<20 and r['caps']['derived_bytes']==256<<20 and b['derived_budget_formula_bytes']==154771339
 assert not any((OWN/name).exists()for name in ['shared_market','INPUT_QA.json','EXPECTED_CANDIDATE.json','GOLD_READY.json','production_output']),'FRESH_INPUT_ONLY_NO_AUTO_RETRY'
 return dict(status='2012_METADATA_SOURCE_PREFLIGHT_NOT_REAL_INPUT_PASS',scope=r['scope'],shape=b['shape'],reference_nodes=len(m.prepare.npz(r['input']['reference_mask'])['dates']),calendar_first=dates[0],calendar_last=dates[-1],last_ready=calendar[-1]['input_ready_at'],derived_budget_formula_bytes=b['derived_budget_formula_bytes'],rss_bytes=1<<30,threads=2,input_qa_actual=False,factor_calls=0)

def main():
 assert sys.argv[1:]in[['metadata'],['preflight'],['run']],'EXPLICIT_METADATA_PREFLIGHT_OR_ROOT_RUN'
 if sys.argv[1:]==['preflight']:print(json.dumps(input_preflight(),ensure_ascii=False));return
 metadata_preflight();old=module(G/'cross26_2011_input_execution_v1/run.py','_original_input_supervisor_function');source=old.SOURCE;m=module(source,'_original2012_phase');m.HERE=H;exec(compile(old.phase_source(),str(source)+':original_input_oneGiB','exec'),vars(m))
 phases=['metadata']if sys.argv[1:]==['metadata']else['prepare','input_qa']
 if phases==['metadata']:assert not OWN.exists(),'PRESERVE_ORIGINAL_METADATA'
 else:input_preflight()
 with(H/('metadata.lock'if phases==['metadata']else'input.lock')).open('x')as lock:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
  for name in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS','ARROW_NUM_THREADS']:os.environ[name]='2'
  try:
   for phase in phases:m.phase(TASK,phase)
  except BaseException as e:
   with(H/'FAILED.json').open('x')as f:json.dump(dict(error=repr(e),retry=False,factor_calls=0),f,indent=2)
   raise
  name='METADATA_TERMINAL.json'if phases==['metadata']else'TERMINAL.json'
  with(H/name).open('x')as f:json.dump(dict(status='ORIGINAL2012_METADATA_NATIVE0_NOT_INPUT_QA'if phases==['metadata']else'ORIGINAL2012_PREPARE_AND_ARRAY_QA_NATIVE0_WAIT_ROOT_NOT_FACTOR_PASS',phases=phases,formal_credit=0,factor_calls=0),f,indent=2)
if __name__=='__main__':main()
