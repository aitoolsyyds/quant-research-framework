"""Original bounded phase contract, no phase starts on preflight."""
from pathlib import Path
import ast,importlib.util,sys,os,signal,fcntl
from work import H,G,V,pin,doc,save,verify,need
import domains
TASK='momvol.own.bound.bucket00.prespecified12'
def supervisor():
 p=G/'fiscal_partial_recovery/supervise.py';s=importlib.util.spec_from_file_location('_momvol_original_bound_supervisor',p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);m.HERE=H
 node,=[n for n in ast.parse(p.read_text()).body if isinstance(n,ast.FunctionDef)and n.name=='phase'];src=ast.get_source_segment(p.read_text(),node);old="cap=(3 if kind=='compute' else 2)*(1<<30)";need(src.count(old)==1,'EXACT_ORIGINAL_RESOURCE_LINE')
 exec(compile(src.replace(old,'cap=1<<30'),str(p)+':momvol_oneGiB','exec'),vars(m))
 need(all(callable(m.phase.__globals__.get(n))for n in ['process_identity','group_rss']),'ORIGINAL_PHASE_INTERFACES_PRESENT');return m

def preflight():
 scope,sample=verify();count_domain=domains.contract(scope);need(not(H/'PREPARED.json').exists()and not(H/'native').exists(),'FRESH_BOUNDED_EXECUTION_ONLY')
 import pyarrow.parquet as pq
 base=['permaticker','month','source_observed_month_row','first_observed_date','vendor_observed_month_count','vendor_history_origin','assumed_available_at','endpoint_source_row_id'];footers=[]
 for kind,ref in scope['source_inputs']['monthly_inputs'].items():
  p=Path(ref['path']);need(p.is_file()and p.stat().st_size==ref['bytes'],'EXISTING_ADMITTED_SOURCE_STAT');schema=pq.read_schema(p);need(all(n in schema.names for n in base),'ACTUAL_A16_EIGHT_FIELDS')
  footers.append(dict(kind=kind,pin=ref,fields={n:str(schema.field(n).type)for n in base},namespace_column='endpoint_source_namespace_id'in schema.names,body_read=False))
 m=supervisor();return dict(status='BOUNDED12_INTERFACE_SCHEMA_METADATA_PREFLIGHT_NO_REAL_GATE',scope=pin(V/'SCOPE_00.json'),prespecified=pin(V/'PRESPECIFIED_00.json'),cases=12,bucket=0,count_domains=count_domain,footers=footers,supervisor_interface_checked=True,rss_cap=1<<30,threads=2,seconds_cap=7200,native_started=False,formal_credit=0)

def main():
 need(sys.argv[1:]in[['preflight'],['run']],'EXACT_CLI')
 if sys.argv[1]=='preflight':r=preflight();(H/'PREFLIGHT.json').write_text(__import__('json').dumps(r,ensure_ascii=False,indent=2));print('PASS metadata/schema/native interfaces; no gate/prepare execution');return
 before=preflight();m=supervisor()
 for key in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS','ARROW_NUM_THREADS']:os.environ[key]='2'
 def stop(signum,frame):raise KeyboardInterrupt('MOMVOL_BOUND_STOP_REQUESTED')
 for signum in [signal.SIGINT,signal.SIGTERM]:signal.signal(signum,stop)
 with (H/'supervisor.lock').open('x')as lock:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB);save(H/'LAUNCH.json',dict(pid=os.getpid(),identity=m.process_identity(os.getpid()),task=TASK,scope=before,formal_credit=0))
  try:
   for phase in ['prepare','expected','produce','check']:m.phase(TASK,phase)
   save(H/'TERMINAL.json',dict(status='ALL12_OWN_BOUND_NATIVE_PHASES0_PENDING_ROOT_ACCEPTANCE_NOT_FINAL',task=TASK,check=pin(H/'CHECK.json'),formal_credit=0,final_factor_certified=False))
  except BaseException as e:
   save(H/'TERMINAL_FAILED.json',dict(status='BOUNDED_PHASE_FAILURE_PRESERVED_NO_RETRY',error_type=type(e).__name__,error=str(e),formal_credit=0));raise
if __name__=='__main__':main()
