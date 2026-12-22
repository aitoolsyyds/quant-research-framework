from pathlib import Path
from types import SimpleNamespace as NS
from copy import deepcopy
from decimal import Decimal
from fractions import Fraction
from datetime import datetime
import ast,io,json,hashlib,os,sys,resource,importlib.util,gzip,pickle,time
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
pa.set_cpu_count(2);pa.set_io_thread_count(2)
H=Path(__file__).resolve().parent;P=H.parent;B=P/'B_D46真实供给工厂_v39';D=P/'D_REAL统一计算入口_v46'
reads=[];cache={};checks=[];failures=[];body_attempts=[];start=time.time()
def sha(b):return hashlib.sha256(b).hexdigest()
def save(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
def read(p):
 p=Path(p).resolve()
 if p not in cache:
  a=p.stat();b=p.read_bytes();z=p.stat();assert(a.st_size,a.st_mtime_ns)==(z.st_size,z.st_mtime_ns)
  cache[p]=b;reads.append(dict(path=str(p),bytes=len(b),sha256=sha(b),mtime_ns=a.st_mtime_ns))
 return cache[p]
def obj(p):return json.loads(read(p))
def ck(ok,name,detail=None):
 checks.append(name)
 if not ok:failures.append(dict(name=name,detail=detail))
def reject(fn,name):
 try:fn()
 except (ValueError,KeyError,TypeError):ck(True,name);return
 ck(False,name)
def mod(name,path):
 path=Path(path);s=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(s);sys.modules[name]=m;exec(compile(read(path),str(path),'exec'),m.__dict__);return m
manifestbytes=read(B/'delivery_manifest.json');assert sha(manifestbytes)=='1c52ce032b4fec3c64b2996087296064b7c97f4a6916cca6a5ed68e0c0924527'
bm=json.loads(manifestbytes)
for pin in bm['files']:
 path=Path(pin.get('path',B/pin['relative_path']));raw=read(path);assert len(raw)==pin['bytes'] and sha(raw)==pin['sha256']
plan=obj(B/'active_factory_plan.json');deps=obj(B/'dependencies.json')
realpaths={p['path'] for f in plan['families'].values() for p in f['inputs']}
# Read events are observed and forbidden input attempts retained; no existing numeric body is authorized.
def observe(event,args):
 if event=='open' and isinstance(args[0],(str,bytes,os.PathLike)):
  path=str(Path(os.fsdecode(args[0])).resolve())
  if path in realpaths:body_attempts.append(path);raise AssertionError('A51_NO_REAL_NUMERIC_BODY')
sys.addaudithook(observe)
for pin in plan['public_pins']:
 raw=read(pin['path']);ck(len(raw)==pin['bytes'] and sha(raw)==pin['sha256'],'public_pin:'+Path(pin['path']).name)
for pin in deps['dependencies']:
 raw=read(pin['path']);ck(len(raw)==pin['bytes'] and sha(raw)==pin['sha256'],'dependency_pin:'+Path(pin['path']).name)
factorymod=mod('_A51_FROZEN_B39',B/'context_factory.py')
# Import actual D46 API, not B39's API.header control double.
oldpath=sys.path[:];sys.path.insert(0,str(D))
api=mod('_A51_ACTUAL_D46',D/'dispatcher.py');support=sys.modules['support'];cat=api.catalog()
for name in ['support.py','family_adapters.py','history_facade.py','beta_facade.py','catalog.json','CODE_READY.json','delivery_manifest.json']:read(D/name)
assert sha(read(D/'dispatcher.py'))=='88159f7336de80d76df6eee3989c7edb4e4e9b2ed51ad9776256a831e9b66858'
f=factorymod.ContextFactory(plan,api);ck(f.preflight()==dict(sources=527,families=8,source_body_reads=0,factor_calls=0),'actual_preflight_stat')
sources=[s for a in plan['families'].values() for s in a['source_ids']]
ck(len(sources)==len(set(sources))==527 and set(sources)==set(cat['records']),'exact527_source_union')
ck(len(plan['families'])==8 and not(set(sources)&set(plan['skip6'])) and len(plan['skip6'])==6,'eight_plus_skip6')
unique={i['path']:i for fam in plan['families'].values() for i in fam['inputs']}
ck(len(unique)==480 and sum(i['bytes'] for i in unique.values())==59717876,'exact480_inputs_59717876')
a49=obj(P/'A_统一REAL真实供给复用计划_v49/family_reuse_plan.json');diff={}
for bid,fam in plan['families'].items():
 old={i['path']:i for i in a49['families'][bid]['inputs']};now={i['path']:i for i in fam['inputs']}
 diff[bid]=dict(added=sorted(now.keys()-old.keys()),removed=sorted(old.keys()-now.keys()))
 for path in old.keys()&now.keys():ck((old[path]['bytes'],old[path]['sha256'])==(now[path]['bytes'],now[path]['sha256']),'A49_unchanged_pin')
 ck(fam['source_ids']==a49['families'][bid]['source_ids'],'A49_source_order_'+bid)
 if bid!='DYNAMIC34':ck(not diff[bid]['added'] and not diff[bid]['removed'],'A49_exact_inputs_'+bid)
save('A49_delta.json',diff)
for bid in plan['families']:reject(lambda bid=bid:f.describe(bid),'missing_supply_no_implicit_read_'+bid)
for sid in plan['skip6']:reject(lambda sid=sid:api.request(sid,api.scope({})),'skip6_'+sid)
# Independent immutable Arrow bytes preserve exact dtype, zero and NULL.
out=pa.BufferOutputStream();pq.write_table(pa.table({'d':pa.array([Decimal('-98765432101234567890.125'),None],type=pa.decimal256(76,18)),'i':pa.array([0,-3],type=pa.int64()),'b':[False,True]}),out)
raw=out.getvalue().to_pybytes();pin=dict(path=str(H/'ARTIFICIAL_BYTES_ONLY.parquet'),bytes=len(raw),sha256=sha(raw));sp=factorymod.SupplyStore({'families':{'T':{'inputs':[pin]}}})
reject(lambda:sp.value(pin),'unsupplied_fixture_no_file');reject(lambda:sp.supply(pin['path'],bytearray(raw)),'mutable_bytes_reject');reject(lambda:sp.supply(pin['path'],raw+b'x'),'wrong_size_pin');bad=bytearray(raw);bad[-1]^=1;reject(lambda:sp.supply(pin['path'],bytes(bad)),'wrong_sha')
sp.supply(pin['path'],raw);decoded=sp.value(pin);ck(type(decoded[0]['d']) is Decimal and decoded[0]['d']==Decimal('-98765432101234567890.125') and decoded[1]['d'] is None,'decimal256_exact_null');ck(type(decoded[0]['i']) is int and decoded[0]['i']==0 and decoded[0]['b'] is False,'int_zero_bool_not_null');ck(sp.value(pin)is decoded,'shared_decode');sp.supply(pin['path'],raw)
ck(api.digest({'v':Decimal('0')})!=api.digest({'v':None}) and api.digest({'v':0})!=api.digest({'v':0.0}),'actual_D46_digest_type_null_zero')
# All four factory methods use actual D46 header/scope/request/digest with artificial payloads.
# Builder substitution is explicit: it tests interface identity/hash/prepare reuse, not math or source decode.
class ControlStore:
 def __init__(self,data):self.data=data;self.decoded={}
 def value(self,p):return self.data[p['path']]
data={p:({'fixture':'ARTIFICIAL_CONTROL','ordinal':i,'zero':0,'null':None,'decimal':Decimal('1.25')} if not p.endswith('.npz') else {'array':np.array([[1.,2.]],dtype=np.float64)}) for i,p in enumerate(unique)}
four=factorymod.ContextFactory(plan,api,store=ControlStore(data),loader=lambda *a:None)
for bid in plan['families']:
 setattr(four,'_prepare_'+bid,lambda module,family:dict(public_control_only=True))
headers={};allrequests=[]
for bid in plan['families']:
 h=four.describe(bid);headers[bid]=h;m=api.scope({bid:h},origin='REAL');api.validate_manifest(m)
 for sid in plan['families'][bid]['source_ids']:
  q=api.request(sid,m);api.validate_context(q,cat['records'][sid],h,m);allrequests.append(q)
 ck(h==api.header(bid,plan['families'][bid]['header_binding']['output_ids'],origin='REAL',input_hash=four.fingerprint(bid),reference_manifest=plan['families'][bid]['header_binding']['reference_manifest'],output_ids_by_source=deepcopy(plan['families'][bid]['header_binding']['output_ids_by_source'])),'actual_header_'+bid)
 o=four.prepare(bid);ck(four.prepare(bid)is o and four.prepare_counts[bid]==1,'shared_prepare_'+bid);ck(four.prepared_fingerprint(bid,o)==h['prepared_context_hash'],'prepared_hash_'+bid)
 reject(lambda bid=bid,o=o:four.prepared_fingerprint(bid,dict(o)),'wrong_instance_'+bid)
ck(len(allrequests)==527,'actual_D46_all527_request_contexts')
# Negative actual D46 metadata checks; no calculate_real/formula.
for bid in plan['families']:
 h=headers[bid];m=api.scope({bid:h},origin='REAL');sid=plan['families'][bid]['source_ids'][0];q=api.request(sid,m)
 for k,v in [('origin','ARTIFICIAL_SYNTHETIC'),('unit_policy_id','wrong'),('reference_manifest','wrong'),('input_manifest_hash','wrong')]:
  bad=dict(h);bad[k]=v;reject(lambda bad=bad:api.validate_context(q,cat['records'][sid],bad,m),'actual_D46_bad_'+bid+'_'+k)
# Endpoint and monthly axis validation independent new synthetic metadata.
ids=['SHARADAR:990301','SHARADAR:990302'];at='2021-01-04T21:00:00+00:00';months=[f'{y:04d}{m:02d}' for y in range(2017,2021) for m in range(1,13) if '201711'<=f'{y:04d}{m:02d}'<='202012']
common=dict(native_axis=ids,calendar=[dict(period_id=m) for m in months],schedule=dict(period_id='202012',asof_index=37,output_ids=ids,signal_available_at=at),source_refs=[])
factorymod.validate_monthly_common(common,ids,[])
for key in ['axis','ids','refs','endpoint','signal']:
 b=deepcopy(common)
 if key=='axis':b['calendar'][4]['period_id']='201701'
 elif key=='ids':b['native_axis']=[ids[0],ids[0]]
 elif key=='refs':b['source_refs']=[{'wrong':True}]
 elif key=='endpoint':b['schedule']['asof_index']=36
 else:b['schedule']['signal_available_at']='2021-01-05T21:00:00+00:00'
 reject(lambda b=b:factorymod.validate_monthly_common(b,ids,[]),'monthly_bad_'+key)
count=factorymod.endpoint_count(lambda p,t:(0,None,at,p));ck(count(ids[0],37)[:2]==(0,None),'endpoint37_zero_unknown')
for t in [True,36,38,-1,37.0]:reject(lambda t=t:count(ids[0],t),'bad_count_endpoint_'+repr(t))
# Isolation restores aliases/path even when a public loader raises.
sentinel=NS(origin='A51');prev=sys.modules.get('runtime');sys.modules['runtime']=sentinel;paths=sys.path[:]
try:
 try:
  with factorymod.import_scope(H):
   ck('runtime' not in sys.modules,'alias_cleared');sys.modules['runtime']=NS();raise ValueError('ARTIFICIAL_EXPECTED')
 except ValueError:pass
 ck(sys.modules['runtime']is sentinel and sys.path==paths,'alias_restored_after_failure')
finally:
 if prev is None:sys.modules.pop('runtime',None)
 else:sys.modules['runtime']=prev
# Static signatures from actual entry definitions, with explicit thin restoration call-site inventory.
review={}
for bid,fam in plan['families'].items():
 tree=ast.parse(read(fam['entry']));review[bid]={'entry':fam['entry'],'definitions':[{'name':n.name,'signature':ast.unparse(n.args)} for n in ast.walk(tree) if isinstance(n,ast.FunctionDef)],'inputs':len(fam['inputs']),'pending':'Actual REAL builders/objects and math require subsequent authorized payload run'}
save('restore_signature_review.json',review)
ck(not body_attempts,'zero_numeric_body_open_attempts');ck(sum(x['bytes'] for x in reads)<64*2**20,'metadata_under64MiB')
rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024);ck(rss<2**30,'RSS_under1GiB')
save('result.json',dict(status='ISSUES' if failures else 'PASS_PUBLIC_PROTOCOL_ONLY',PID=os.getpid(),checks=len(checks),failures=failures,checks_named=checks,requests_validated=527,real_builder_executions=0,artificial_control_four_methods=8,numeric_body_reads=0,numeric_attempts=body_attempts,metadata_cached_bytes=sum(x['bytes'] for x in reads),RSS_peak_bytes=rss,seconds=time.time()-start))
save('read_ledger.json',dict(reads=reads,numeric_body_reads=0,scope='Public/control cached buffers plus input stat only; prior interactive public excerpts separately not syscall-metered'))
print('A51',os.getpid(),'FAILURES',len(failures),'CHECKS',len(checks),'BYTES',sum(x['bytes'] for x in reads),flush=True)
sys.path[:]=oldpath
sys.exit(bool(failures))
