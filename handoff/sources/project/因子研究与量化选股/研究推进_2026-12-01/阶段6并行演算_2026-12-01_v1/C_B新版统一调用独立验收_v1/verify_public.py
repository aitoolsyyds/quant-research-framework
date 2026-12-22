from pathlib import Path
import sys,json,hashlib,time,os,resource,copy
from fractions import Fraction as F
from unittest.mock import patch
P=Path(__file__).resolve().parent; B=P.parent/'B_阶段6统一调用_v12'; A=P.parent/'A_统一引擎全范围接口审查_v21'
sys.path.insert(0,str(B)); start=time.monotonic(); checks=[]; failures=[]
def put(n,x): (P/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
manifest=json.loads((B/'delivery_manifest.json').read_text()); before=[]
for v in manifest['files']:
 p=Path(v['path']); q=pin(p);assert all(q[k]==v[k] for k in ['bytes','sha256']);before.append(q)
checks.append('51_FROZEN_FILES_BYTES_SHA_MATCH')
from api import Registry,calculate_batch
import prepared_technical as prep
import stc_adapter as stc
r=Registry();records=r.data['records'];assert len(records)==533
from collections import Counter
inventory=[]
batches=json.loads((A/'shared_extension_batches.json').read_text())['batches']; mapping={s:b['batch'] for b in batches for s in b['source_ids']};assert len(mapping)==533
for sid,record in records.items():
 row=dict(source_id=sid,source_version=record['source_version'],A21_batch=mapping[sid],accepted_case=record['accepted_case'],execution_state=record['execution_state'],route_count=len(record['routes']),routes=[])
 for rt in record['routes']:
  row['routes'].append({k:rt.get(k) for k in ['route_id','group','project_version','input_basis','parameters','variant_key','execution_version','registered_seed_start']})
 inventory.append(row)
put('scope_inventory_533.json',inventory);checks.append('533_EXACT_ID_A21_PARTITION_JOIN')
# Actual registry calls, not invoking fixed case workers.
calls=[]
for sid in ['TALIB::SMA','TALIB::EMA','TALIB::WMA','TALIB::CDLHAMMER','TALIB::STC']:
 rt=r.routes(sid)[0];kw={k:rt.get(k) for k in ['project_version','input_basis','parameters','variant_key']}; kw['source_version']=records[sid]['source_version'];call=r.call(sid,**kw);calls.append(call)
 for key,value in [('source_version','UNREGISTERED'),('project_version','UNREGISTERED'),('variant_key','UNREGISTERED')]:
  bad=dict(kw);bad[key]=value
  try:r.call(sid,**bad)
  except Exception as e:checks.append(dict(case=sid+'_'+key,layer='REGISTRY_METADATA',error=type(e).__name__+':'+str(e)))
  else:raise AssertionError('WRONG_BINDING_ACCEPTED')
checks.append('5_SOURCE_MULTIGROUP_ACTUAL_REGISTRY_RESOLVE')
# No real/fixed dispatcher calls. Unknown origin must reject without launch.
with patch('api.subprocess.run',side_effect=AssertionError('WORKER_MUST_NOT_START')):
 try:calculate_batch(calls[:1],scope={'origin':'UNKNOWN','version':'UNKNOWN'},registry=r)
 except ValueError as e:checks.append(dict(case='UNKNOWN_SCOPE',error=str(e),layer='DISPATCH_METADATA'))
 else:raise AssertionError('UNKNOWN_SCOPE_ALLOWED')
# Existing artificial metadata only; no old packet read. Test actual declared C root gate.
m=json.loads((P.parent/'B_阶段6统一调用_v10/tests/shared_prefix/input_manifest.json').read_text());scope=copy.deepcopy(m['scope']);scope['seed_starts']={}; c=calls[0]
for rt in r.routes(c['source_id']):
 if rt['route_id']==c['route_id']:d=rt['source_entry']
m['scope']=scope;m['logical_fields']=sorted(d.get('fields',['close']));m['packet']=dict(path=str(P/'NOT_CREATED_ARTIFICIAL.parquet'),bytes=1,sha256='0'*64)
put('artificial_gate_manifest.json',m);bind=pin(P/'artificial_gate_manifest.json')
try:prep.preflight([c],scope,bind,dict(artifact_root=str(P/'not_created_run'),resume=False),r)
except ValueError as e:
 assert str(e)=='UNAPPROVED_ARTIFICIAL_INPUT_ROOT';checks.append(dict(case='C_ROOT_NOT_IN_FIXED_APPROVAL',layer='PRE_BODY_ROOT_GUARD',error=str(e)));failures.append(dict(issue='C_QA_ROOT_UNREGISTERED',status='BLOCKED_END_TO_END_ARTIFICIAL_ONLY',fix='B implement separately approved narrow root pin; do not bypass existing guard'))
else:raise AssertionError('UNAPPROVED_C_ROOT_ALLOWED')
# Public export adapter really invokes pinned helper; independent rational enclosure properties.
class Box:
 bits=256
 def __init__(self,a,b):self.a,self.b=a,b
 def fractions(self):return self.a,self.b
 def record(self):return dict(lo=str(self.a),hi=str(self.b),bits=self.bits,origin='ARTIFICIAL')
def z(a,b):return dict(state='CERTIFIED',outputs=[Box(a,b)],first_branches=[],certificates=[])
for v in [F(-100),F(-1),F(0),F(1),F(100),F(1,3),F(-1,3)]:
 out=stc.endpoint(z(v,v));assert out[1]=='CERTIFIED_RATIONAL_TARGET';err=abs(F(out[0])-v);assert err<=F(1,10**12)+F(1,10**10)*abs(v);checks.append('STC_POINT_'+str(v))
for a,b in [(F(-2),F(2)),(F(0),F(1)),(F(-1),F(0))]:
 out=stc.endpoint(z(a,b));assert out[0] is None and out[1]=='HOLD_ENCLOSURE_FLOAT_EXPORT_BOUND';checks.append('STC_WIDE_ENCLOSURE_HELD_'+str((a,b)))
assert stc.endpoint(dict(state='UNRESOLVED_RANGE',unresolved_range='ARTIFICIAL'))[0] is None;checks.append('STC_UNCERTIFIED_NULL')
_,bindings=stc.public_bindings();put('actual_STC_public_bindings.json',bindings)
# Physical float64 contract tested without loading any input table.
import pyarrow as pa
schema=prep.expected_schema();assert all(schema.field(f).type==pa.float64() for f in prep.FIELDS);assert schema.field('available_at').type==pa.timestamp('ns',tz='UTC');checks.append('EXACT_FLOAT64_SCHEMA_NO_COERCION_CONTRACT')
for v in before:assert pin(Path(v['path']))==v
put('source_bindings.json',dict(manifest=pin(B/'delivery_manifest.json'),files=before,A21_manifest=pin(A/'delivery_manifest.json')))
result=dict(status='PARTIAL_PUBLIC_COMPONENTS_PASS_ARTIFICIAL_INTEGRATION_ROOT_BLOCKED',checks=checks,issues=failures,PID=os.getpid(),seconds=time.monotonic()-start,RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,registry_states=dict(Counter(x['execution_state']for x in inventory)),registered_routes=sum(x['route_count']for x in inventory),paid_payload_reads=0,old_trace_body_reads=0,artificial_packet_reads=0,fixed_workers_started=0,independent_formula_rederivation=False,source_before_after_unchanged=True)
assert result['RSS_bytes']<=512*1024**2;assert result['seconds']<120
put('result.json',result); print(json.dumps(result,ensure_ascii=False),flush=True)
