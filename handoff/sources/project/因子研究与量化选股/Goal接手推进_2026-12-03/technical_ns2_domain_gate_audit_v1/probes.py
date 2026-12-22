"""Original metadata guards/cache identities only. No factor, quote or kernel calls."""
from pathlib import Path
from types import SimpleNamespace
from dataclasses import replace
from datetime import date,datetime
from threading import RLock
import sys,json,importlib.util,hashlib,os,gzip,csv
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent;BASE=GOAL.parent;PIPE=BASE/'本地自动流水线_2026-12-03';CAND=GOAL/'technical_ns2_adapter_candidate_v1'
def pin(path):
 p=Path(path).resolve();b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def doc(path):return json.loads(Path(path).read_bytes())
def digest(x):return hashlib.sha256(json.dumps(x,sort_keys=True,separators=(',',':'),ensure_ascii=False,allow_nan=False).encode()).hexdigest()
def load(path,name):
 sp=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(sp);sys.modules[name]=m;sp.loader.exec_module(m);return m
def deny(event,args):
 if event=='open'and isinstance(args[0],(str,bytes,os.PathLike))and Path(os.fsdecode(args[0])).suffix in['.parquet','.npy','.npz']:raise PermissionError('METADATA_ONLY_NO_QUOTES_OR_ARRAYS')
sys.addaudithook(deny)
candidate=load(PIPE/'technical_adapter/incremental_recursive_candidate_v2/candidate.py','_audit_original_candidate')
sys.path.insert(0,str(CAND));context=load(CAND/'context.py','context');ctx=context.Context.real();ctx.adopt(context.pin(CAND/'ROOT_PROFILE_ADOPTION.json'))
checks=[]
def reject(name,fn,reason):
 try:fn()
 except(ValueError,AssertionError)as e:assert reason in str(e),(name,str(e));checks.append(dict(name=name,result='REJECTED_AS_REQUIRED',reason=reason))
 else:raise AssertionError(name)
original_api=SimpleNamespace(origin='REAL',mod=SimpleNamespace(digest=digest))
reqpath=GOAL/'technical_ns2_production_candidate_v2/scopes/bucket_27/2024/ns2/requests/641563.json';req=doc(reqpath);ctx.validate_request(req)
prov=dict(origin='REAL',snapshot=req['snapshot'],calendar_id='B54_REAL_CAL_'+req['calendar']['sha256'],open_projection_sha=req['native_index']['sha256'],base_supply_sha=req['input_manifest_sha256'])
bpath=GOAL/'technical_ns2_production_candidate_v2/scopes/bucket_27/2024/ns2/runs/641563/641563/source_frame/BOUNDARY.json';actual=doc(bpath);bound=context.NS2Boundary(**actual['boundary'])
# Actual previously produced boundary metadata; observed keys use audited census dates only.
with gzip.open(req['calendar']['path'],'rt')as f:timeline=list(csv.DictReader(f))
calendar=[dict(date=a['session_date'],close_at=datetime.fromisoformat(a['close']).isoformat(),ready_at=datetime.fromisoformat(z['close']).isoformat())for a,z in zip(timeline,timeline[1:])if bound.calendar_start<=a['session_date']<=bound.coverage_end]
observed={date.fromisoformat(d):None for n,d in ctx.rows if n==bound.native_id and d<=bound.coverage_end}
assert ctx.anchor(original_api,bound,calendar,observed,prov)==bound.coverage_start;checks.append(dict(name='adopted_context_actual_boundary_metadata_anchor',result='PASSED',raw_source_qa_recomputed=False))
basebound=SimpleNamespace(origin='REAL',namespace=1,native_id=122988);baseline=candidate.endpoint_scope(original_api,basebound,prov,'PRICE265_NATIVE_HISTORY_ASOF_XNAS_DAILY_V1_CANDIDATE');assert baseline.namespace==1
checks.append(dict(name='original_ns1_endpoint_scope',result='PASSED',native=122988))
reject('actual_ns2_rejected_by_original_endpoint_scope',lambda:candidate.endpoint_scope(original_api,bound,prov,'PRICE265_NATIVE_HISTORY_ASOF_XNAS_DAILY_V1_CANDIDATE'),'EXACT_RECURSIVE_NUMERIC_SCOPE')
# Proposal feasibility only: exact original dataclass, namespace2 remains explicit.
scope=candidate.Scope(bound.native_id,2,'REAL',prov['snapshot']+'_'+digest(prov),prov['calendar_id'],'close','PRICE265_NATIVE_HISTORY_ASOF_XNAS_DAILY_V1_CANDIDATE')
class RT:
 def __init__(self):self.modules={};self.ht_cache={};self.cert_cache={};self.ht='old_ht';self.stc='old_stc';self.rsi='old_rsi';self.rsi_oracle='old_oracle'
 def named(self,name):raise AssertionError('NO_KERNEL_CALL:'+name)
 def module(self,*a):raise AssertionError('NO_NUMERIC_MODULE_CALL')
rt=RT();api=SimpleNamespace(engine=SimpleNamespace(runtime=rt,recursive=SimpleNamespace(checked=lambda *a:(_ for _ in()).throw(AssertionError('NO_KERNEL_PIN')))),mod=SimpleNamespace(LOCK=RLock()))
with candidate.using_reuse(api,scope)as pool:
 assert pool.scope is scope and pool.scope.namespace==2 and pool.rt.modules=={}and not hasattr(pool.rt,'rsi_oracle');checks.append(dict(name='original_using_reuse_accepts_exact_Scope_namespace2',result='PASSED'))
 pool.require_scope(scope);key=(f'SHARADAR:{scope.native}',scope.prepared_snapshot,scope.calendar_id,0,100);pool.check_key(key)
 for field,value in [('namespace',1),('origin','ARTIFICIAL_NATIVE_SHAPE'),('native',641950),('prepared_snapshot',scope.prepared_snapshot+'_DIFFERENT'),('calendar_id',scope.calendar_id+'_DIFFERENT'),('profile','OTHER'),('role','open')]:
  reject('require_scope_reject_'+field,lambda field=field,value=value:pool.require_scope(replace(scope,**{field:value})),'RECURSIVE_NUMERIC_SCOPE_CHANGED')
 for label,k in [('native',('SHARADAR:1',*key[1:])),('snapshot',(key[0],'OTHER',*key[2:])),('calendar',(key[0],key[1],'OTHER',*key[3:])),('ordinal',(key[0],key[1],key[2],3,2))]:reject('endpoint_key_'+label,lambda k=k:pool.check_key(k),'RECURSIVE_NUMERIC_ENDPOINT_KEY')
 # Source-independent bytes only: fake builder, no indicator or numerical kernel.
 calls=[];name=('metadata_fixture',);result=pool.get(name,[1.0,2.0],lambda:calls.append('build')or'OPAQUE_AUDIT_RESULT');assert result=='OPAQUE_AUDIT_RESULT'
 assert pool.get(name,[1.0],lambda:(_ for _ in()).throw(AssertionError('CACHE_MISS')))=='OPAQUE_AUDIT_RESULT'and calls==['build']
 assert next(iter(pool.trajectories))[0]is scope;checks.append(dict(name='cache_identity_includes_full_namespace2_Scope',result='PASSED'))
 reject('ht_kind_gate_before_math',lambda:pool.ht([1.0]*68,'OTHER',key),'HT_MINIMUM_OR_KIND')
 reject('stc_parameter_gate_before_math',lambda:pool.stc([1.0]*68,dict(fast=12,slow=50,cycle=10),key),'STC_EXACT_PROFILE_AND_MINIMUM')
 reject('rsi_minimum_gate_before_math',lambda:pool.rsi([1.0]*14),'RSI_MINIMUM_15_CLOSES')
 reject('nested_reuse_rejected',lambda:candidate.using_reuse(api,scope).__enter__(),'RECURSIVE_REUSE_ALREADY_ACTIVE')
assert (rt.ht,rt.stc,rt.rsi)==('old_ht','old_stc','old_rsi');checks.append(dict(name='original_runtime_methods_restored',result='PASSED'))
reject('Reuse_rejects_non_original_Scope_class',lambda:candidate.Reuse(RT(),None,SimpleNamespace(**scope.__dict__)),'EXACT_RECURSIVE_NUMERIC_SCOPE')
reject('Reuse_rejects_nonclose_role',lambda:candidate.Reuse(RT(),None,replace(scope,role='open')),'EXACT_RECURSIVE_NUMERIC_SCOPE')
# Same artificial scope labels/native apart from namespace cannot alias trajectory identities.
f1=replace(scope,native=77,namespace=1);f2=replace(f1,namespace=2)
p1=candidate.Reuse(RT(),None,f1);p2=candidate.Reuse(RT(),None,f2)
a=p1.get(('fixture',),[1.0],lambda:'NS1_OPAQUE');b=p2.get(('fixture',),[1.0],lambda:'NS2_OPAQUE')
assert a!=b and set(p1.trajectories).isdisjoint(p2.trajectories);checks.append(dict(name='namespace1_2_identical_fixture_labels_do_not_alias',result='PASSED'))
# Raw Scope/Reuse are transport types, not authority: factory must reject unknown namespace itself.
untrusted=candidate.Reuse(RT(),None,replace(f2,namespace=999));assert untrusted.scope.namespace==999;checks.append(dict(name='raw_Scope_Reuse_not_an_admission_boundary',result='ACCEPTS_UNTRUSTED_SCOPE_CONFIRMED_FACTORY_REQUIRED'))
result=dict(status='ORIGINAL_SCOPE_REUSE_METADATA_PROBES_ONLY_NOT_V3_ADOPTION',checks=checks,count=len(checks),pins=[pin(candidate.__file__),pin(reqpath),pin(bpath),pin(CAND/'ROOT_PROFILE_ADOPTION.json')],quote_payload_reads=0,numeric_kernels_called=0,production_calls=0,formal_credit=0)
print(json.dumps(result))
