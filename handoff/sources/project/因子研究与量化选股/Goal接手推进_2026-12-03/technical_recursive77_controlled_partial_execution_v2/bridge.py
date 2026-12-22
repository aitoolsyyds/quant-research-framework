from pathlib import Path
from types import FunctionType,SimpleNamespace
import ast,importlib.util,json,sys,hashlib,time,os
H=Path(__file__).resolve().parent;G=H.parent;Q=G/'technical_recursive77_block_queue_v1';V1=G/'technical_recursive77_controlled_partial_candidate_v1';S=G/'technical_recursive_source_sink_candidate_v1'
def load(p,n):
 sp=importlib.util.spec_from_file_location(n,p);m=importlib.util.module_from_spec(sp);sys.modules[n]=m;sp.loader.exec_module(m);return m
C=load(V1/'control.py','_controlled_v1_frozen_boundaries');pin,doc=C.pin if hasattr(C,'pin')else (None),C.doc
# Original helper owns streamed pinning and writes, not this adapter.
B=load(Q/'api.py','_controlled_exact_original_q_api');pin,checked,save=B.pin,B.checked,B.save
assert B.H==Q and Path(B.__file__).resolve()==Q/'api.py'
R=load(H/'reuse.py','_new_controlled_partial_honest_reuse')

def config():
 p=doc(H/'PLAN.json')
 for key in ['day_view','full_block_plan','source_index','first69_protocol','first69_control','first69_release','source_reuse','source_sink','source_adapter','original_phase','original_time_code','original_time_api','readback_source']:checked(p[key])
 assert p['original_time_owner']==str(Q)and p['block']=='block_236'and p['day']=='2024-12-12'and Path(p['original_day'])==Q/'scopes/block_236/days/2024-12-12'
 full,_=B.scope(Path(p['original_day']),False);view,_=B.view(Path(p['original_day']),False);assert view['keys']==107 and view['days']==[p['day']]and view['sources']==C.doc(V1/'PLAN.json')['full_sources']
 return p,view

def release():
 for r in doc(H/'RELEASE.json')['pins']:checked(r)
 return config()
def selection(stage):
 p,_=release();r=doc(H/'ROOT_SELECTION.json');assert r['status']=='ROOT_CONTROLLED_PARTIAL_EXACT_DAY_PHASES_SELECTED'and r['release']==pin(H/'RELEASE.json')and r['plan']==pin(H/'PLAN.json')and stage in r['stages']and r['original_day']==p['original_day'],'EXACT_NEW_SELECTION_NOT_OLD_FAILED_OWNER'

def stage_scope(stage):
 assert stage in ['partial69','inspect94','remaining8','storage'];return H/'attempts'/('remaining8'if stage=='storage'else stage)

def remaining(scope,p,kind):
 assert B.H==Q and Path(scope).parent==H/'attempts'and p['id']=='block_236','EXACT_TIME_AND_ATTEMPT_OWNER'
 cfg,original=config();oldkind='compute'if kind=='compute'else'storage';base=C.original_remaining(Path(cfg['original_day']),original,oldkind,B)
 charges=[]
 for f in (H/'attempts').glob('*/native/*/*.time_charge.json'):
  c=doc(f);assert c['block']==p['id']and c['lane']in ['compute','storage'];bound=doc(checked(c['time_binding']));assert bound['original_block']==p['id']and bound['lane']==c['lane']and bound['release']==pin(H/'RELEASE.json')
  if c['native_exit']:
   e=doc(checked(c['native_exit']));assert e['source']=='OWN_SUBPROCESS_WAIT'and type(e['native_exit'])is int and e['seconds']==c['seconds']
  else:assert c['source']=='OBSERVED_SUPERVISOR_WALL_NATIVE_EXIT_UNKNOWN'
  if c['lane']==base['lane']:charges.append(dict(original_block=p['id'],lane=c['lane'],id=str(f.resolve()),seconds=c['seconds']))
 # These attempts are outside Q: original_remaining cannot have counted these paths.
 assert not H.is_relative_to(Q);return C.add_charges(base,charges)

def guard(p):
 snap=B.budget(p);A=B.A.A;extended=A.BudgetMetadata(snap.scope_id,snap.master_pin,snap.roots+(H,),snap.adopted_payloads,snap.output_cap,snap.disk_reserve)
 return A.stat_budget(extended)

def total_bytes(p):
 snap=B.budget(p);files={}
 for root in snap.roots+(H,):
  for f in root.rglob('*'):
   if f.is_file()and '__pycache__'not in f.parts:files[str(f.resolve())]=f.stat().st_size
 for path,n,sha in snap.adopted_payloads:assert path.stat().st_size==n;files[str(path.resolve())]=n
 return sum(files.values())

def native(stage,kind,resultname):
 cfg,p=config();scope=stage_scope(stage);root=scope/'native'/p['task'];l=doc(root/(kind+'.launch.json'));e=doc(root/(kind+'.exit.json'));r=doc(scope/resultname);allocation=doc(root/(kind+'.time_budget.json'));T=load(Q/'time_budget.py','_exact_controlled_native_validator');argv=[str(G.parents[1]/'.venv-qlib/bin/python'),'-B','-u',str(scope/'recover.py'),kind,p['task']];T.validate(l,e,argv,allocation);assert l['pid']==e['pid']==r['pid']
 return dict(launch=pin(root/(kind+'.launch.json')),exit=pin(root/(kind+'.exit.json')),result=pin(scope/resultname))

def admit_inspection():
 cfg,p=config();record=native('inspect94','inspect','INSPECTION.json');i=doc(stage_scope('inspect94')/'INSPECTION.json');r=doc(H/'ROOT_PARTIAL_ADOPTION.json')
 assert r['status']=='ROOT_CONTROLLED_PARTIAL69_NATIVE0_AND_INDEPENDENT94_ADOPTED_NOT_FULL_COMPUTE'and r['release']==pin(H/'RELEASE.json')and r['inspection']==record['result']and r['partial_native']==native('partial69','compute','PARTIAL_RESULT.json')and i['partial_native_exit']==0,'CONTROLLED_PARTIAL_ACTUAL_LINEAGE_ADOPTION'
 return i

def bound(stage):
 cfg,p=config();scope=stage_scope(stage);short=sys.modules.get('source_reuse');assert short is None or Path(short.__file__).resolve()==G/'technical_recursive77_recovery_queue_v3/source_reuse.py','NO_SHORT_MODULE_ALIAS'
 ns,proof=B.bound(Path(cfg['original_day']),False);ns.update(H=scope,TASK=p['task'],guard=guard,selection=lambda kind,_:selection(stage));oldload=ns['load'];holder={}
 inspection=admit_inspection()if stage=='remaining8'else None
 def loader(path,name):
  if Path(path)==S/'sink.py':
   original=load(S/'sink.py','_controlled_original_sink');return SimpleNamespace(SourceSink=original.SourceSink if inspection is None else R.sink_class(original.SourceSink,inspection))
  if Path(path)==S/'adapter.py':
   original=load(S/'adapter.py','_controlled_original_full77_adapter')
   def factory(run,sink,observe):
    if inspection is not None:return R.bind(original,run,sink,observe,inspection)
    class Capture(C.Boundary):
     def save_source(self,sid,day,rows):
      if self.scope_sha is None:self.scope_sha=rows[0]['candidate_scope_sha256']
      return super().save_source(sid,day,rows)
    boundary=Capture(cfg['day'],sink,observe,None);holder['boundary']=boundary;return C.bind_first69(run,boundary)
   return SimpleNamespace(bind=factory)
  return oldload(path,name)
 ns['load']=loader;return ns,p,holder,proof


def compute69():
 selection('partial69');ns,p,holder,proof=bound('partial69');scope=stage_scope('partial69');proxy=SimpleNamespace(partial=lambda:holder['boundary'].partial());captured={}
 def capture(r):captured.update(r)
 def unwind(r):save(scope/'UNWIND_EVENT.json',r|dict(diagnostic_only_not_additional_time_charge=True,budget_debit_source='PARENT_NATIVE_PHASE_EXIT_OR_UNKNOWN_SUPERVISOR_WALL_ONLY'))
 result=C.invoke(lambda:ns['compute'](p),proxy,capture,unwind)
 assert result==captured and result['complete']is False
 return result|dict(pid=os.getpid(),original_day=config()[0]['original_day'],full77_request_unchanged=True,canonical_root=str(scope/'canonical'/config()[0]['day']),partial_native_success_only=True,new_formula_scope=69,remaining8_not_run=True)

def inspect94():
 selection('inspect94');cfg,plan=config();chain=native('partial69','compute','PARTIAL_RESULT.json');partial=doc(stage_scope('partial69')/'PARTIAL_RESULT.json');assert partial['keys']==94 and partial['complete']is False
 r=audit_body(stage_scope('partial69'),cfg['day'],plan);assert r['scopes']=={partial['candidate_scope_sha256']}
 return dict(status='INDEPENDENT_CONTROLLED_PARTIAL69_NATIVE0_94_NOT_FULL107',pid=os.getpid(),sources=69,keys=94,remaining_sources=plan['sources'][69:],remaining_keys=13,candidate_scope_sha256=partial['candidate_scope_sha256'],groups=r['groups'],states=r['states'],compressed_bytes=r['compressed_bytes'],raw_bytes=r['raw_bytes'],partial_native=chain,partial_compute_exit=chain['exit'],partial_native_exit=0,producer_success=False,original_failed_native_claim=False,original_numeric_samples=0,all_keys_independent_arithmetic=False,new_factor_calls=0)

def compute8():
 selection('remaining8');ns,p,holder,proof=bound('remaining8');result=ns['compute'](p);assert result['keys']==107
 return result|dict(pid=os.getpid(),status='FULL107_MIXED_CONTROLLED_PARTIAL69_AND_NEW8_PENDING_COLD_NOT_ALL77_RECOMPUTED',controlled_partial_inspection=pin(stage_scope('inspect94')/'INSPECTION.json'),original_failed_exit_claim=False,new_source_groups=8,inherited_source_groups=69)

def storage():
 selection('storage');native('remaining8','compute','NUMERICAL_RESULT.json');ns,p,holder,proof=bound('storage');result=ns['storage'](p);assert result['keys']==107;return result|dict(pid=os.getpid(),mixed_controlled_partial_lineage=True,original_failed_exit_claim=False)


def audit_body(scope,day,plan):
 original=G/'technical_recursive77_v2_failure_audit_v1/audit.py';raw=original.read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef)and n.name=='main');text=ast.get_source_segment(raw,node);body=text[text.index(' qa=load('):text.index(' out=dict(')]
 old="assert events[-1]['stage']=='operator_enter'and events[-1]['source_id']==plan['sources'][69]=='TALIB::HT_DCPHASE'";new="assert events[-1]['stage']=='source_released'and events[-1]['source_id']==plan['sources'][68]";assert body.count(old)==1;body=body.replace(old,new);assert body.replace(new,old)==text[text.index(' qa=load('):text.index(' out=dict(')]
 O=load(original,'_unchanged_canonical94_audit_body');ns=vars(O)|dict(H=H,G=G,SCOPE=Path(scope),DAY=day,plan=plan)
 ending=" return dict(groups=groups,scopes=scopes,states=dict(states),compressed_bytes=compressed,raw_bytes=raw_total)\n"
 exec(compile('def audit_body():\n'+body+ending,str(original)+':controlled_native0_original_wire_body','exec'),ns);return ns['audit_body']()
