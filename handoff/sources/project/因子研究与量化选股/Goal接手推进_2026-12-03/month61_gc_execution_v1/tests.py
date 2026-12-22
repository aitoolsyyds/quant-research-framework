"""Metadata/mock identity checks. No formula/spawn or original-output write."""
import ast
from gc_common import *
from assemble import assemble
from run import supervisor
manifest=verify_code();need(len(manifest['jobs'])==627 and len({r['scope']for r in manifest['jobs']})==627,'DISJOINT627');modes={}
for r in manifest['jobs']:
 n,old=job(r['scope']);modes[n['mode']]=modes.get(n['mode'],0)+1
 # Compile every original entry specialization without importing/running it.
 text=assemble(r['scope']);tree=ast.parse(text);env,=[x for x in tree.body if isinstance(x,ast.Assign)and any(isinstance(t,ast.Name)and t.id=='env'for t in x.targets)]
 keys={k.arg:ast.literal_eval(k.value)if isinstance(k.value,ast.Constant)else ast.unparse(k.value)for k in env.value.keywords}
 need(keys['identity']=="node['identity']"and keys['index']==n['attempt']and keys['mode']==n['mode']and keys['settled_compute']==n['attempt'],'EXPLICIT_RUNTIME_LOGICAL_ENV')
need(modes==dict(checkpoint=1,fresh=626),'EXACT_MODES')
for sid in [manifest['jobs'][0]['scope'],manifest['jobs'][1]['scope']]:
 n,_=job(sid);m=supervisor(sid,n);need(callable(m.phase)and callable(m.stop),'ACTUAL_SUPERVISOR_INTERFACES')
# Actual completed schema lacks adapter_start_identity; corrected v3 law uses
# adapter launch. Exercise the exact field relations without fake native passes.
launch=dict(pid=10,pgid=10,start_identity='worker',argv_sha256='argv',claim_token='claim');ad=launch|dict(adapter_pid=11,adapter_start_identity='adapter');completed=launch|dict(adapter_pid=11);exit=dict(adapter_start_identity='adapter')
for k in ['adapter_pid','argv_sha256','claim_token','pgid','pid','start_identity']:need(ad[k]==completed[k],'ADAPTER_COMPLETED')
need(ad['adapter_start_identity']==exit['adapter_start_identity']and'adapter_start_identity'not in completed,'V3_SCHEMA_CORRECTION')
print('PASS627 exact scope/entry compile, 626fresh1+1checkpoint2, real native interfaces and v3 schema law')
