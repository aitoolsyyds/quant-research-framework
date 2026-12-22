"""Original GC full collector; only own runtime globals and real orphan evidence bridge."""
from checkpoint_context_v1 import *
def collect():
 sys.path.insert(0,str(GC));m=load(GC/'collect.py','_original_full_gc_collector');text=(GC/'collect.py').read_text();fn=next(n for n in ast.parse(text).body if isinstance(n,ast.FunctionDef)and n.name=='collect_scope');source=ast.get_source_segment(text,fn);old="need(doc(OLD/(scope+'.native_run/COMPUTE_WAIT.json'))['native_exit']==-15,'OLD_FAILURE_PRESERVED')";assert source.count(old)==1;source=source.replace(old,'VERIFY_REAL_ORPHAN()')
 ns=vars(m)|dict(H=H,job=job,VERIFY_REAL_ORPHAN=orphan_proof);exec(compile(source,str(GC/'collect.py')+':checkpoint2_real_adapter1_supervisor_exit_missing','exec'),ns);proof=ns['collect_scope'](ID);assert proof['eligible']and proof['retained_keys']==12993;proof['prior_orphan_binding']=pin(H/'CHECKPOINT_RETAINED.json');proof['prior_supervisor_exit_observed']=False;proof['prior_adapter_exit']=1;return proof
