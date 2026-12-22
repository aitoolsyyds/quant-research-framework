"""037-only complete original MISS transaction. No formula or HELD shortcut."""
from datetime import datetime
from fractions import Fraction
from hashlib import sha256
from pathlib import Path
import json,os
from time import perf_counter
OP_FIELDS=('ranks','traces','node_stats','sums','prices')
CTX_FIELDS=('refs','unknown','known_nulls','max_clock','ref_limit','trace_nodes')
LABELS=('037_first_history_only','037_second_current_only')
def pack(v):
 if v is None or type(v)in(bool,int,str):return [type(v).__name__,v]
 if type(v)is Fraction:return ['Fraction',v.numerator,v.denominator]
 if type(v)is datetime:return ['datetime',v.isoformat()]
 if type(v)is float:raise ValueError('UNDECLARED_FLOAT_STATE_NOT_EXACT')
 if type(v)in(list,tuple):return [type(v).__name__,[pack(x)for x in v]]
 if type(v)is set:return ['set',sorted((pack(x)for x in v),key=blob)]
 if type(v)is dict:return ['dict',[[pack(k),pack(x)]for k,x in v.items()]]
 raise ValueError('UNKNOWN_STATE_TYPE:'+type(v).__name__)
def unpack(v):
 t=v[0]
 if t in['NoneType','bool','int','str']:return v[1]
 if t=='Fraction':return Fraction(v[1],v[2])
 if t=='datetime':return datetime.fromisoformat(v[1])
 if t in['list','tuple','set']:return {'list':list,'tuple':tuple,'set':set}[t](unpack(x)for x in v[1])
 if t=='dict':return {unpack(k):unpack(x)for k,x in v[1]}
 raise ValueError('UNKNOWN_CACHE_SCHEMA_TYPE')
def blob(v):return json.dumps(v,ensure_ascii=False,separators=(',',':'),allow_nan=False).encode()
def digest(v):return sha256(blob(v)).hexdigest()
def snapshot(op):return pack(dict(op={k:getattr(op,k)for k in OP_FIELDS},ctx={k:getattr(op.ctx,k)for k in CTX_FIELDS}))
def monotone(old,new):
 if type(old)is dict:
  if type(new)is not dict or not all(k in new and pack(new[k])==pack(v)for k,v in old.items()):raise ValueError('NONMONOTONE_DICT')
 elif type(old)is list:
  if type(new)is not list or pack(new[:len(old)])!=pack(old):raise ValueError('NONMONOTONE_LIST')
 elif type(old)is set:
  if type(new)is not set or not old<=new:raise ValueError('NONMONOTONE_SET')
 else:return

def validate_transition(before,after):
 b,a=unpack(before),unpack(after)
 for domain,fields in [('op',OP_FIELDS),('ctx',CTX_FIELDS)]:
  if tuple(b[domain])!=fields or tuple(a[domain])!=fields:raise ValueError('EXACT_STATE_FIELDS')
  for k in fields:monotone(b[domain][k],a[domain][k])
 if b['ctx']['ref_limit']!=a['ctx']['ref_limit']:raise ValueError('ORIGINAL_REF_LIMIT_NOT_RESTORED')

def restore(op,after):
 a=unpack(after)
 for target,domain,fields in [(op,'op',OP_FIELDS),(op.ctx,'ctx',CTX_FIELDS)]:
  for k in fields:
   old,new=getattr(target,k),a[domain][k]
   if type(old)is dict:
    for key,value in new.items():
     if key not in old:old[key]=value
   elif type(old)is list:old.extend(new[len(old):])
   elif type(old)is set:old.update(new)
   else:setattr(target,k,new)

def pin(p):
 p=Path(p);b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=sha256(b).hexdigest())
def checked(r):
 if pin(r['path'])!=r:raise ValueError('PIN_DRIFT')
 return Path(r['path'])

def semantic(contract):
 # Same content/order may be owned by different hardlink paths across buckets.
 return contract|dict(input_pins=[{'bytes':r['bytes'],'sha256':r['sha256']}for r in contract['input_pins']])

def bind(op,original,directory,contract,events):
 """original must be original bound C47 miss/hit, below original rank guard."""
 root=Path(directory);root.mkdir(exist_ok=True);active=[]
 expected={'schema','source_id','source_pins','input_pins','carrier_shape','carrier_native_columns','context_ids','namespace_candidates','source_version','project_version','parameters','variant_key','window_rule','calendar_order','tie_order','scope_policy','full_reference_pool_confirmed'}
 if set(contract)!=expected or contract['schema']!='C47_037_FULL_MISS_TRANSACTION_V1' or contract['source_id']!='FORMULAIC101:037' or contract['namespace_candidates']!=21052 or contract['full_reference_pool_confirmed']is not False:raise ValueError('EXACT037_CONTRACT')
 for ref in contract['source_pins']+contract['input_pins']:checked(ref)
 if op.ctx.ids!=contract['context_ids']:raise ValueError('FULL_CONTEXT_ID_ORDER')
 def ranked(label,t,fn,ranker=None):
  # Nested calls always execute actual original; outer snapshot includes every child cache/side effect.
  if active:return original(label,t,fn,ranker)
  ctx=op.ctx
  if label not in LABELS or ranker is not None or ctx.current_source_id!=contract['source_id'] or not 0<=t<len(ctx.cal):raise ValueError('UNSUPPORTED037_NODE')
  if (label,t)in op.ranks:return original(label,t,fn,ranker)
  transaction_start=perf_counter();before=snapshot(op)
  schedule={k:v for k,v in ctx.schedule.items()if k!='output_ids'}
  key=pack(dict(contract=semantic(contract),label=label,index=t,period=ctx.cal[t],pool=ctx.dto['pools'][t],schedule=schedule,signal=ctx.signal,ref_limit=ctx.ref_limit,before=before))
  name=digest(key);path=root/(name+'.json')
  if path.exists():
   doc=json.loads(path.read_bytes())
   if set(doc)!={'schema','key','before','after','after_sha256','creator_contract'} or doc['schema']!='C47_037_FULL_MISS_TRANSACTION_V1' or doc['key']!=key or semantic(doc['creator_contract'])!=semantic(contract) or doc['before']!=before or digest(doc['after'])!=doc['after_sha256']:raise ValueError('CACHE_BINDING_OR_BODY_DRIFT')
   validate_transition(before,doc['after']);restore(op,doc['after'])
   if snapshot(op)!=doc['after'] or (label,t)not in op.ranks:raise ValueError('EXACT_MISS_REPLAY')
   events.append(dict(kind='COLD_FULL_MISS_REPLAY',label=label,index=t,cache=pin(path),transaction_seconds=perf_counter()-transaction_start,original_miss_seconds=0));return op.ranks[label,t]
  active.append((label,t))
  original_start=perf_counter()
  try:value=original(label,t,fn,ranker)
  finally:active.pop()
  if (label,t)not in op.ranks or value is not op.ranks[label,t]:raise ValueError('ORIGINAL_RETURN_CACHE_ALIAS')
  original_seconds=perf_counter()-original_start
  after=snapshot(op);validate_transition(before,after);doc=dict(schema='C47_037_FULL_MISS_TRANSACTION_V1',creator_contract=contract,key=key,before=before,after=after,after_sha256=digest(after));raw=blob(doc)
  # Exclusive immutable publish. A racing complete different node is rejected, never replaced.
  temp=root/(name+'.'+str(os.getpid())+'.pending')
  with temp.open('xb')as f:f.write(raw);f.flush();os.fsync(f.fileno())
  try:os.link(temp,path)
  except FileExistsError:
   if path.read_bytes()!=raw:raise ValueError('CACHE_RACING_DIFFERENT_CONTENT')
  else:pass
  temp.unlink();events.append(dict(kind='ORIGINAL_FULL_MISS_PERSISTED',label=label,index=t,cache=pin(path),transaction_seconds=perf_counter()-transaction_start,original_miss_seconds=original_seconds));return value
 return ranked
