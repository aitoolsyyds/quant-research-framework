"""Original hook and contract, private lifecycle functions and immutable legacy-cache routing."""
from pathlib import Path
from types import FunctionType
import importlib.util,sys,json
HERE=Path(__file__).resolve().parent;G=HERE.parent;OLD=G/'cross26_037_production_cache_candidate_v1';FIX=G/'cross26_037_snapshot_publish_memory_v1'
def load(path,name):
 s=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m
# Original entire helper module retains its mathematical/typed validation global namespace.
tx=load(OLD/'transaction.py','_037_original_full_transaction');fix=load(FIX/'transaction.py','_037_reviewed_memory_functions')
for name in ['pin','publish']:setattr(tx,name,FunctionType(getattr(fix,name).__code__,vars(tx),name))
_original_bind=tx.bind

def reuse_bind(op,original,*args,**kw):
 required={(x['label'],x['period'])for x in json.loads((HERE/'PLAN.json').read_bytes())['readonly_mapping']}
 def refuse_recomputed_miss(label,t,fn,ranker=None):
  if(label,t)not in op.ranks and(label,op.ctx.cal[t]['period_id'])in required:raise ValueError('EXACT_RETAINED_NODE_KEY_MISMATCH_NO_RECOMPUTE')
  return original(label,t,fn,ranker)
 return _original_bind(op,refuse_recomputed_miss,*args,**kw)
tx.bind=reuse_bind
prior=sys.modules.get('transaction');sys.modules['transaction']=tx
try:_source=load(OLD/'integration.py','_037_original_integration_namespace')
finally:
 if prior is None:sys.modules.pop('transaction',None)
 else:sys.modules['transaction']=prior
ns=vars(_source)|dict(HERE=HERE,BASELINE=HERE/'readonly_reuse',tx=tx)
for name in ['compiled_segment','creator','hook']:ns[name]=FunctionType(getattr(_source,name).__code__,ns,name)
compiled_segment,creator,hook=[ns[k]for k in ['compiled_segment','creator','hook']]
Events=_source.Events;PIPE=_source.PIPE;V6=_source.V6;BASELINE=HERE/'readonly_reuse'
