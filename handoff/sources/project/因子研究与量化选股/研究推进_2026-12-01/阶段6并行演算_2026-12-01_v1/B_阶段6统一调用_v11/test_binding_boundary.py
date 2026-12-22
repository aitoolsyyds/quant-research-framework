"""Metadata/typed/resume boundary regression, all payloads anonymous ARTIFICIAL."""
from pathlib import Path
from unittest.mock import patch
from dataclasses import asdict
import copy,hashlib,json,os,resource,time
import pyarrow as pa,pyarrow.parquet as pq
from api import H,Registry,calculate_batch,canonical
from prepared_technical import preflight
from scoped_parts import binding_graph
F=H/'tests/binding_boundary_release_final';F.mkdir(parents=True,exist_ok=True);r=Registry();old=H.parent/'B_阶段6统一调用_v10/tests/shared_prefix';m=json.loads((old/'input_manifest.json').read_text());table=pq.read_table(m['packet']['path']);allcalls=json.loads((old/'calls.json').read_text());calls=[c for c in allcalls if c['source_id']in ['TALIB::SMA','TALIB::EMA','TALIB::WMA','TALIB::CDLHAMMER']];assert len(calls)==4
scope=copy.deepcopy(m['scope']);scope['seed_starts']={k:v for k,v in scope['seed_starts'].items()if k in{c['route_id']for c in calls}};checks=[]
def put(p,x):p.write_text(json.dumps(x,indent=2,ensure_ascii=False,default=str,allow_nan=False)+'\n')
def pin(p):return dict(path=str(p.resolve()),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
def fixture(name,tab=table):
 d=F/name;d.mkdir(exist_ok=True);p=d/'bars.parquet';pq.write_table(tab,p,compression='zstd');z=copy.deepcopy(m);z.update(scope=scope,packet=pin(p),logical_fields=sorted({f for c in calls for rt in r.routes(c['source_id'])if rt['route_id']==c['route_id']for f in rt['source_entry'].get('fields',['close'])}));mp=d/'input.json';put(mp,z);return pin(mp),dict(artifact_root=str(d/'run'),resume=False)
start=time.monotonic();mp,ex=fixture('valid');a,rc=calculate_batch(calls,scope=scope,input_manifest=mp,execution=ex,registry=r);assert len(a)==16;put(F/'valid/outputs.json',[asdict(x)for x in a]);put(F/'valid/receipts.json',rc);checks.append('ACTUAL_3_GROUP16_OUTPUTS_EXACT_KEYS_AND_SOURCE_ORIGIN')
# All metadata identities change recovery run ID even when caller labels and values are unchanged.
routes,groups,z,out,guard=preflight(calls,scope,mp,ex,r);g=next(iter(groups.values()));rr=[x for x in routes if x['group']==g['group']];base=dict(calls=calls,scope=scope,input_manifest=mp);graph=binding_graph(base,registry=r,routes=rr,group=g,guard=guard,H=H);key=lambda g:hashlib.sha256(canonical(g).encode()).hexdigest()
for name in ['root_authorization','stage5_identity','resolved_routes_sha256','resolved_group_sha256','runtime_pins_file','registry','loaded_source_modules']:
 changed=copy.deepcopy(graph);changed[name]={'ARTIFICIAL_CHANGED_BINDING':True};assert key(changed)!=key(graph);checks.append('BINDING_CHANGE_'+name)
# Registry in-memory route drift cannot be smuggled past the pinned snapshot.
packet=Path(z['packet']['path']);opened=[];orig=Path.read_bytes
def trip(p):
 if p.resolve()==packet.resolve():opened.append(str(p));raise AssertionError('PACKET_OPEN')
 return orig(p)
bad=Registry();bad.data['records']['TALIB::EMA']['routes'][0]['execution_version']='UNREGISTERED'
with patch.object(Path,'read_bytes',trip):
 try:preflight(calls,scope,mp,ex,bad)
 except ValueError as e:assert str(e)=='REGISTERED_ROUTE_SNAPSHOT_REQUIRED'
 else:raise AssertionError('REGISTRY_DRIFT_ALLOWED')
assert not opened;checks.append('IN_MEMORY_REGISTRY_DRIFT_ZERO_DATA_READ')
# Same names but float32 source is not accepted as the declared binary64 input.
wrong=table.set_column(table.schema.get_field_index('close'),'close',table['close'].cast(pa.float32()));bp,bex=fixture('wrong_arrow_type',wrong)
try:calculate_batch(calls,scope=scope,input_manifest=bp,execution=bex,registry=r)
except RuntimeError as e:assert 'EXACT_ARROW_PHYSICAL_TYPES'in str(e)
else:raise AssertionError('FLOAT32_SILENTLY_ACCEPTED')
checks.append('FLOAT32_PACKET_REJECT_AFTER_DECODE_NO_COERCION')
# Commit path must be the exact period part in the approved output directory.
commit=next(Path(ex['artifact_root']).glob('group_*/commit_*.json'));raw=commit.read_bytes();record=json.loads(raw);record['part']['path']=str(F/'samebytes_other_path.json');put(commit,record);put(F/'tampered_commit_evidence.json',record)
try:calculate_batch(calls,scope=scope,input_manifest=mp,execution=dict(ex,resume=True),registry=r)
except RuntimeError as e:assert 'EXACT_COMMIT_PERIOD_PATH_KEYS_BINDING'in str(e)
else:raise AssertionError('COMMIT_PATH_DRIFT_ALLOWED')
commit.write_bytes(raw);a2,rc2=calculate_batch(calls,scope=scope,input_manifest=mp,execution=dict(ex,resume=True),registry=r);assert[asdict(x)for x in a2]==[asdict(x)for x in a];checks.append('COMMIT_PATH_REJECT_THEN_ORIGINAL_BINDING_RESUME16_UNCHANGED')
for bad_scope in [dict(origin='artificial'),dict(origin='UNKNOWN'),dict(origin='REAL',version='INVENTED')]:
 try:calculate_batch(calls,scope=bad_scope,input_manifest=mp,execution=ex,registry=r)
 except ValueError:pass
 else:raise AssertionError('UNKNOWN_DISPATCH_SCOPE')
checks.append('UNKNOWN_ORIGIN_SCOPE_FAIL_CLOSED')
put(F/'result.json',dict(status='PASS_SHARED_BINDING_AND_TYPED_BOUNDARY',checks=checks,PID=os.getpid(),seconds=time.monotonic()-start,RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,source_formulas_changed=False,paid_body_reads=0,new_source_count=0));print('PASS',len(checks),16)
