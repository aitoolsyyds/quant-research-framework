"""One post-daily037 hook under unchanged original rank guard; other25 branches untouched."""
from pathlib import Path
from types import FunctionType
import ast,copy,importlib.util,json,os,sys
import transaction as tx
HERE=Path(__file__).resolve().parent;G=HERE.parent;PIPE=G.parent/'本地自动流水线_2026-12-03';V6=G/'cross26_block_continuation_candidate_v6';BASELINE=G/'cross26_node_miss_cache_candidate_v1'
def load(path,name):
 s=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m

def compiled_segment(plan):
 adapter=load(V6/'adapter.py','_original_v6_segment_adapter');proof={}
 def compile_hook(module,filename,mode):
  before=ast.dump(module);sites=[]
  for node in ast.walk(module):
   if isinstance(node,ast.For):
    for index,n in enumerate(node.body):
     if isinstance(n,ast.Assign)and ast.unparse(n)=="op, short = rt.c.daily(core, sid, block[0]['asof_index'])":sites.append((node,index))
  if len(sites)!=1:raise ValueError('EXACT_ONE_POST_DAILY_SITE')
  parent,index=sites[0];insert=ast.parse("if sid=='FORMULAIC101:037': INSTALL_037(op,core,r,cp)").body[0];parent.body.insert(index+1,insert);restored=copy.deepcopy(module)
  for node in ast.walk(restored):
   if isinstance(node,ast.For):node.body=[n for n in node.body if ast.dump(n)!=ast.dump(insert)]
  if ast.dump(restored)!=before:raise ValueError('UNMODIFIED_V6_BODY_REVERSE_AST')
  ast.fix_missing_locations(module);proof.update(status='ORIGINAL_V6_SEGMENT_BODY_PLUS_ONE037_HOOK_ONLY',injection_sites=1,reverse_ast_exact=True,other25_hook_not_called=True,ast_sha256=tx.sha256(ast.dump(module).encode()).hexdigest());return compile(module,filename,mode)
 fn=FunctionType(adapter.segment_compute.__code__,vars(adapter)|dict(compile=compile_hook));code,extra,_=fn(plan['original_producer'],plan['offsets']);return code,extra,proof

class Events:
 def __init__(self,path):self.path=path
 def append(self,event):
  with self.path.open('a')as f:f.write(json.dumps(event,ensure_ascii=False,sort_keys=True)+'\n');f.flush()

def creator(plan):
 sys.path.insert(0,str(PIPE/'scheduler_v2'));from processes import process_identity
 pid=os.getpid();return dict(pid=pid,identity=list(process_identity(pid)),argv=list(sys.argv),runtime_argv=list(sys.orig_argv),task=plan['task'],scope=dict(year='2011',bucket=4,offsets=plan['offsets']),program=tx.pin(HERE/'recover.py'),code_release=tx.pin(HERE/'CODE_RELEASE.json'),request=plan['request'])

def hook(plan,events):
 evidence=creator(plan);reference=json.loads((BASELINE/'baseline/RESULT.json').read_bytes())['contract'];source_component=Path(plan['source_component']['path'])
 def install(op,ctx,r,cp):
  if ctx.current_source_id!='FORMULAIC101:037'or op.ctx is not ctx or type(op).__name__!='Special':raise ValueError('EXACT037_OP')
  spec=next(x for x in r['sources']if x['source_id']=='FORMULAIC101:037');input_refs=[r['input'][k]for k in ['calendar','reference_mask','output_mask','node_proofs']]+cp['files']
  contract=reference|dict(input_pins=input_refs,carrier_shape=cp['shape'],carrier_native_columns=cp['native_columns'],context_ids=ctx.ids,source_version=spec['source_version'],project_version=spec['project_version'],parameters=spec['parameters'],variant_key=spec['variant_key'],window_rule=dict(full_slots=spec['full_slots'],fields=spec['fields'],rank_prefix=9),calendar_order=[x['period_id']for x in ctx.cal],tie_order=dict(context_ids=ctx.ids,reference_members_order='Original reference_pools sorted eligible IDs'))
  if tx.semantic(contract)!=tx.semantic(reference):raise ValueError('DIAGNOSTIC_TO_PRODUCTION_FULL_CONTRACT_DRIFT')
  original=op.ranked;cached=tx.bind(op,original,HERE/'private_node_cache',contract,events,creator=evidence,readonly_seed=BASELINE/'node_cache',seed_pins=plan['seed_pins'],forbid_seed_period='2011-01-03')
  def checked_callback(label,t,fn,ranker=None):
   names={tx.LABELS[0]:'hist037',tx.LABELS[1]:'current037'}
   if label not in names or ranker is not None or fn.__code__.co_names!=(names[label],)or fn.__code__.co_freevars!=('self','t')or Path(fn.__code__.co_filename)!=source_component:raise ValueError('EXACT_FROZEN037_CALLBACK')
   cells=dict(zip(fn.__code__.co_freevars,[c.cell_contents for c in fn.__closure__],strict=True))
   if cells['self']is not op or cells['t']!=t:raise ValueError('EXACT037_NO_OUTPUT_NATIVE_CAPTURE')
   return cached(label,t,fn,ranker)
  op.ranked=checked_callback
 return install
