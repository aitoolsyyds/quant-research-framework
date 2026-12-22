"""One existing NativePrefix subset; prepare only until ROOT starts compute."""
from pathlib import Path
from collections import Counter
from datetime import date
from types import MethodType
from hashlib import sha256
import importlib.util,json,os,sys
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent;BASE=GOAL.parent;PIPE=BASE/'本地自动流水线_2026-12-03';OLD=GOAL/'technical_ns2_production_candidate_v3/scopes/bucket_27/2024/ns1';NATIVE=109467

def pin(p):
 b=Path(p).read_bytes();return dict(path=str(p),bytes=len(b),sha256=sha256(b).hexdigest())
def checked(ref):assert pin(ref['path'])==ref,'IMMUTABLE_PIN_DRIFT';return Path(ref['path'])
def doc(p):return json.loads(Path(p).read_bytes())
def save(p,x):
 with p.open('x')as f:json.dump(x,f,ensure_ascii=False,indent=2);f.write('\n')
 return pin(p)
def module(p,name):
 sp=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(sp);sys.modules[name]=m;sp.loader.exec_module(m);return m

def context():
 plan=doc(HERE/'PLAN.json')
 for ref in plan['source_pins']+doc(HERE/'CODE_RELEASE.json')['pins']:checked(ref)
 p=module(GOAL/'technical_ns2_production_candidate_v3/production.py','_first8_original_production');adapter=p.binding(OLD);annual,entry,book,base,req,spec,oracle,targets=adapter.basis(NATIVE)
 assert req==doc(OLD/'requests/109467.json') and plan['day']in targets[NATIVE],'ORIGINAL_SCOPE_REQUEST_DAY'
 batch=base.module(req['code']['batch'],'_first8_original_batch');core=base.module(base.pin(batch.BASE),'_first8_original_core');catalog=base.obj(req['component_catalog'])
 assert req['component_catalog']==base.pin(batch.PLAN)and req['component_catalog']['sha256']==batch.PLAN_SHA
 allids=[r['source_id']for r in catalog['sources']];routes=doc(checked(plan['route_plan']));rec=[s for s in allids if routes['records'][s]['group']=='S03'];shared=[s for s in allids if s not in rec and not s.startswith('QLIB::')]
 assert shared[:8]==plan['sources'] and not set(plan['sources']).intersection(rec),'EXACT_FIRST8_ORIGINAL_EFFECTIVE_ORDER'
 cal=core.as_sessions(base.consume(req['calendar'],2<<20));nplan=base.obj(req['native_index']);start,finish=nplan['accepted_range'];cal=[s for s in cal if start<=s['date']<=targets[NATIVE][-1]]
 positions={x['date']:i for i,x in enumerate(cal)};end=positions[plan['day']];assert end>=199
 checkpoint=base.module(catalog['upstream_code']['checkpoint'],'_first8_original_checkpoint')
 source=Path(plan['cached_native']);bound=doc(source/'source_frame/BOUNDARY.json');scope=doc(source.parent/'SCOPE.json');cb=scope|dict(native=NATIVE,end=targets[NATIVE][-1]);raw=checkpoint.load(source/'source_frame',cb)[0][NATIVE];assert len(raw)==6794 and scope['input']==req['input_manifest_sha256'] and scope['schedule']==req['target_sha256']
 boundary=annual.PRODUCER.D74Boundary(**bound['boundary']);windows=bound['windows'];assert boundary.native_id==NATIVE and boundary.qualification_target_sha256==req['target_sha256']
 return plan,p,annual,base,req,spec,oracle,targets,batch,core,catalog,cal,raw,boundary,windows

def prepare():
 plan,p,annual,base,req,spec,oracle,targets,batch,core,catalog,cal,raw,boundary,windows=context();idx=next(i for i,x in enumerate(cal)if x['date']==plan['day']);cases=[x for x in oracle['expected_rows']+oracle['stc_expected_rows']if x['key'][0]==plan['day']and x['key'][1]=='SHARADAR:109467'and x['key'][2]in plan['sources']]
 assert len(cases)==1 and cases[0]['key'][2]=='TALIB::SMA','ORIGINAL_PRESPECIFIED_SMA_ONLY'
 return dict(status='FIRST8_ORIGINAL_API_SUBSET_PREPARE0_NO_FACTOR',pid=os.getpid(),sources=plan['sources'],day=plan['day'],request=pin(OLD/'requests/109467.json'),components=sum(len(r['components'])for r in catalog['sources']if r['source_id']in plan['sources']),original_finite_container_sessions=200,container_first=cal[idx-199]['date'],container_last=cal[idx]['date'],cached_rows=len(raw),raw_input_window_unchanged=True,original_gold_keys=[x['key']for x in cases],api_runtime_not_constructed=True,factor_calls=0)

def compute():
 plan,p,annual,base,req,spec,oracle,targets,batch,core,catalog,cal,raw,boundary,windows=context();prepared=doc(HERE/'PREPARED.json');exit=doc(HERE/'native/finite8.109467.20240102/prepare.exit.json');assert exit['source']=='OWN_SUBPROCESS_WAIT'and exit['native_exit']==0 and exit['reason']is None and exit['pid']==prepared['pid']
 # This is the only future numerical call: original runtime and original supported subset API.
 batch,codec,rt,frame=base.runtime(req);api=rt[2]
 provenance=dict(origin=api.origin,snapshot=req['snapshot'],calendar_id=api.origin_prefix+'CAL_'+req['calendar']['sha256'],open_projection_sha=req['native_index']['sha256'],base_supply_sha=req['input_manifest_sha256'])
 obs,opening=rt[3].cache_rows(raw,NATIVE,(cal[0]['date'],targets[NATIVE][-1]),api,origin=api.origin);del raw
 view,slots,visible,opens=annual.PRODUCER.clip(boundary,cal,obs,opening,windows,plan['day'])
 sys.path.insert(0,str(GOAL/'technical_27_2024_memory_candidate_v1'));import observe;monitor=observe.Monitor(HERE/'STAGES.jsonl',collect=False)
 original_evaluate=api.engine._evaluate
 def record(stage,sid,count=None,error=None):
  with(HERE/'SOURCE_EVENTS.jsonl').open('a')as f:
   f.write(json.dumps(dict(stage=stage,source_id=sid,returned_rows=count,error=error,pid=os.getpid(),rss=observe.current_rss()),sort_keys=True)+'\n');f.flush();os.fsync(f.fileno())
 def evaluate(instance,ctx,sid,prepared):
  record('source_enter',sid)
  try:answer=original_evaluate(ctx,sid,prepared)
  except BaseException as exc:record('source_error',sid,error=type(exc).__name__);raise
  record('source_return',sid,count=len(answer));return answer
 api.engine._evaluate=MethodType(evaluate,api.engine)
 monitor.event('before_original_finite8',dict(slots=slots))
 rows=batch.NativePrefix(rt,NATIVE,slots,visible,opens,provenance).rows(list(spec['appointments'].values()),[plan['day']],plan['sources'])
 monitor.event('after_original_finite8',dict(rows=rows));core.validate_rows(rows,catalog,{})
 expected={(plan['day'],'SHARADAR:109467',s['source_id'],c)for s in catalog['sources']if s['source_id']in plan['sources']for c in s['components']};assert len(rows)==len(expected)==prepared['components']and{tuple(r[k]for k in codec.KEY)for r in rows}==expected
 # No annual/day completion claim. Write only this explicit partial group wire checkpoint.
 output=HERE/'GROUP.jsonl';rows.sort(key=lambda r:tuple(r[k]for k in codec.KEY))
 with output.open('xb')as f:
  for row in rows:f.write(codec.fiscal.line(row))
 qa=module(GOAL/'technical_27_2024_firstblock_qa_v1/qa.py','_first8_original_qa_helpers');entry,_,_,_,_,_,checker,_=qa.metadata_dependencies();gold={tuple(x['key']):x for x in oracle['expected_rows']if x['key'][0]==plan['day']and x['key'][1]=='SHARADAR:109467'and x['key'][2]in plan['sources']};deps={tuple(x['key']):x['ordered_close_role_dependencies']for x in doc(checked(oracle['ordered_dependencies']))if tuple(x['key'])in gold};found=set();visitor,_=qa.original_visit(entry,gold,deps,oracle,checker,found)
 for row in rows:visitor(row)
 assert found==set(gold)and len(found)==1
 return dict(status='FINITE_FIRST8_NATIVE_API_EXACT_GROUP_AND_ORIGINAL1_SMA_SAMPLE0_PARTIAL_ONLY',pid=os.getpid(),sources=plan['sources'],day=plan['day'],keys=len(rows),states=dict(Counter(r['status']for r in rows)),group_wire=pin(output),original_numeric_samples=1,other7_sources_not_independently_arithmetic_recomputed=True,full265_complete=False,formal_credit=0)

def main():
 assert len(sys.argv)==3 and sys.argv[1]in['prepare','compute']and sys.argv[2]=='finite8.109467.20240102';kind=sys.argv[1];result=globals()[kind]();save(HERE/('PREPARED.json'if kind=='prepare'else'GROUP_RESULT.json'),result);print(json.dumps(result,ensure_ascii=False))
if __name__=='__main__':main()
