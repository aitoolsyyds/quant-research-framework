"""One fixed serial queue using original phase supervisor, no scheduler/math/ledger."""
from pathlib import Path
import json,sys,fcntl,os
import entry as E
H=E.H;G=E.G;P=E.P
ORIGINAL=E.load(G/'cross26_2011_input_execution_v1/run.py','_original_input_phase_source')
PHASES=('metadata','prepare','input_qa')

def native(directory,kind,actual_task):
 d=Path(directory);l=E.doc(d/(kind+'.launch.json'));e=E.doc(d/(kind+'.exit.json'))
 E.need(e['source']=='OWN_SUBPROCESS_WAIT' and e['native_exit']==0 and e['reason'] is None and e['pid']==l['pid'] and e['identity']==l['identity'] and l['rss_cap']==1<<30 and e['peak_sampled_rss']<=1<<30,'ACTUAL_YEAR_NATIVE0_IDENTITY_CAP')
 recover=d.parents[1]/'recover.py';E.need(l['argv']==[str(G.parents[1]/'.venv-qlib/bin/python'),'-B','-u',str(recover),kind,actual_task],'EXACT_YEAR_NATIVE_ARGV')
 return dict(launch=E.pin(d/(kind+'.launch.json')),exit=E.pin(d/(kind+'.exit.json')))

def state(d,phase):
 if(d/(phase+'.exit.json')).exists():return 'VALIDATE_NATIVE'
 if any((d/(phase+suffix)).exists()for suffix in ['.launch.json','.log']):return 'INTERRUPTED_NO_RETRY'
 return 'FRESH'

def file_stamp(ref):
 p=Path(ref['path']);st=p.stat();E.need(st.st_size==ref['bytes'] and p.is_file()and not p.is_symlink(),'EXACT_PREPARED_BUFFER_METADATA');return dict(pin=ref,device=st.st_dev,inode=st.st_ino,bytes=st.st_size,mtime_ns=st.st_mtime_ns)

def accepted_input(year):
 r,b=E.verify_metadata(year);own=E.owner(year);qa=E.doc(own/'INPUT_QA.json');cpref=E.pin(own/'shared_market/INPUT_READY.json');cp=E.doc(own/'shared_market/INPUT_READY.json')
 E.need(qa['status']=='YEAR_SHARED_INPUT_BINDING_ARRAY_QA_NOT_FACTOR_PASS' and qa['capsule']==cpref and cp['request']==E.pin(own/'REQUEST.json') and cp['model']==r['input']and cp['shape']==b['shape']and cp['native_columns']==b['native_columns'],'EXACT_ACCEPTED_YEAR_INPUT_QA_AND_SOURCE')
 prepare=Path(qa['prepare_exit']['path']);E.need(prepare.name=='prepare.exit.json'and E.pin(prepare)==qa['prepare_exit'],'ACTUAL_PREPARE_RECEIPT_PIN')
 d=prepare.parent;E.need(d.name==E.task(year),'INPUT_YEAR_TASK_IDENTITY');proofs={phase:native(d,phase,E.task(year))for phase in ['prepare','input_qa']}
 # Native QA already validated buffers; reuse stored hashes and file identities, do not reread quote/cache payloads.
 buffers=[file_stamp(ref)for ref in cp['files']];E.need({Path(ref['pin']['path']).stem for ref in buffers}=={'values','states','source_ordinals'},'EXACT_THREE_ORIGINAL_ARRAYS')
 return dict(status='ORIGINAL_YEAR_INPUT_NATIVE_QA_METADATA_VALIDATED_NOT_FACTOR',year=year,scope=r['scope'],input_qa=E.pin(own/'INPUT_QA.json'),capsule=cpref,source_scope_release=E.pin(own/'SCOPE_RELEASE.json'),native=proofs,buffers=buffers,new_raw_quote_reads_during_readback=0,new_prepare_calls_during_readback=0,buffer_payload_rehashed_during_readback=False,factor_calls=0,formal_credit=0)

def run_year(year):
 E.geometry(year);root=E.native_root(year);done=root/'ACCEPTED_INPUT.json';own=E.owner(year);d=root/'native'/E.task(year)
 if done.exists():
  old=E.doc(done);now=accepted_input(year);E.need(old==now,'PREVIOUS_ACCEPTED_INPUT_METADATA_DRIFT');return dict(year=year,result='REUSED_NATIVE_QA_NO_BUFFER_READ',receipt=E.pin(done))
 if(own/'INPUT_QA.json').exists():
  proof=accepted_input(year);E.atomic(done,proof);return dict(year=year,result='ADOPTED_EXISTING_NATIVE_QA_NO_BUFFER_READ',receipt=E.pin(done))
 E.need(not own.exists()or(d/'metadata.exit.json').exists(),'UNOWNED_PARTIAL_METADATA_PRESERVE')
 for phase in PHASES:
  status=state(d,phase);E.need(status!='INTERRUPTED_NO_RETRY','INTERRUPTED_PHASE_PRESERVE_NO_RETRY')
  if status=='FRESH':
   m=E.load(ORIGINAL.SOURCE,'_original_year_native_'+year);m.HERE=root;exec(compile(ORIGINAL.phase_source(),str(ORIGINAL.SOURCE)+':same_original_oneGiB','exec'),vars(m));m.phase(E.task(year),phase)
  native(d,phase,E.task(year))
  if phase=='metadata':E.verify_metadata(year)
 proof=accepted_input(year);E.atomic(done,proof);return dict(year=year,result='NEW_ORIGINAL_INPUT_AND_ARRAY_QA_NATIVE0_NOT_FACTOR',receipt=E.pin(done))

def main():
 E.need(sys.argv[1:]==['run'],'ROOT_RUN_ONLY_NO_AUTOMATIC_START')
 for ref in E.doc(H/'RELEASE.json')['pins']:E.checked(ref)
 plan=E.doc(H/'PLAN.json');E.need(plan['years']==list(E.YEARS),'FIXED_SUPPORTED_YEAR_ORDER')
 E.need(not(H/'FAILED.json').exists(),'PRIOR_QUEUE_FAILURE_NO_AUTOMATIC_RETRY')
 with(H/'queue.lock').open('a')as lock:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
  for key in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS','ARROW_NUM_THREADS']:os.environ[key]='2'
  completed=[]
  try:
   for year in plan['years']:
    result=run_year(year);completed.append(result);E.atomic(H/'receipts'/(year+'.json'),result)if not(H/'receipts'/(year+'.json')).exists()else E.need(E.doc(H/'receipts'/(year+'.json'))['receipt']==result['receipt'],'YEAR_RECEIPT_IDEMPOTENCE')
   terminal=dict(status='ALL11_ORIGINAL_YEAR_INPUTS_NATIVE_QA_COMPLETE_NOT_FACTOR',years=completed,factor_calls=0,formal_credit=0)
   if(H/'TERMINAL.json').exists():
    old=E.doc(H/'TERMINAL.json');E.need(old['status']==terminal['status'] and [r['receipt']for r in old['years']]==[r['receipt']for r in completed],'TERMINAL_NATIVE_QA_RECEIPT_DRIFT')
   else:E.atomic(H/'TERMINAL.json',terminal)
  except BaseException as e:E.atomic(H/'FAILED.json',dict(error=repr(e),completed=completed,retry=False,factor_calls=0));raise
if __name__=='__main__':main()
