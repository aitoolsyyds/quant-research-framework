from pathlib import Path
from types import FunctionType,SimpleNamespace
import importlib.util,sys,ast,os,json
H=Path(__file__).resolve().parent;G=H.parent;V3=G/'technical_recursive77_controlled_partial_execution_v3'
def load(p,n):
 s=importlib.util.spec_from_file_location(n,p);m=importlib.util.module_from_spec(s);sys.modules[n]=m;s.loader.exec_module(m);return m
OLD=load(V3/'bridge.py','_profile_original_v3_bridge');Q=OLD.Q;B=OLD.B;A=OLD.A;pin,checked,doc,save=OLD.pin,OLD.checked,OLD.doc,OLD.save

def config():
 cfg=doc(H/'PLAN.json');profile=doc(checked(cfg['resource_profile']));l=profile['limits'];assert profile['version']=='RESOURCE_PROFILE_20261204_USER_HEADROOM_V1'and l['technical_process_tree_rss_bytes']==2<<30 and l['technical_year_output_bytes']==1<<30 and l['technical_block_active_bytes']==128<<20 and l['technical_threads']==2
 OLD.config();full,_=B.view(Path(cfg['original_day']),False);p=full|dict(rss_cap=l['technical_process_tree_rss_bytes'],output_cap=l['technical_year_output_bytes'],disk_reserve=l['min_disk_free_bytes']);return cfg,p,l

def release():
 for r in doc(H/'RELEASE.json')['pins']:checked(r)
 return config()
def selection(kind,p):
 cfg,exact,l=release();r=doc(H/'EXECUTION_SELECTION.json');assert r['status']=='DELEGATED_ORIGINAL_FULL77_UNDER_APPROVED_HEADROOM_PROFILE'and r['release']==pin(H/'RELEASE.json')and r['plan']==pin(H/'PLAN.json')and r['profile']==cfg['resource_profile']and r['stages']==['compute','storage']and p==exact,'EXACT_NEW_FULL77_RESOURCE_SELECTION'

def scope():return H/'native_day'
def budget(p):
 cfg,_,l=config();old=OLD.snapshot(p);return A.BudgetMetadata(old.scope_id,old.master_pin,old.roots+(H,),old.adopted_payloads,l['technical_year_output_bytes'],l['min_disk_free_bytes'])
def guard(p):return A.stat_budget(budget(p))
def total_bytes(p):return guard(p)

def remaining(path,p,kind):
 assert Path(path)==scope()and kind in ['compute','storage'],'EXACT_PROFILE_OWNER_AND_PHASE'
 base=OLD.remaining(V3/'attempts'/'partial69',p,kind)
 # V3 never launched: oldV2 exact5.2164 remains; new own phases are charged once below.
 for f in scope().glob('native/*/*.time_charge.json'):
  c=doc(f);binding=doc(checked(c['time_binding']));assert c['block']==p['id']and binding['release']==pin(H/'RELEASE.json')and binding['lane']==c['lane']
  if c['native_exit']:
   e=doc(checked(c['native_exit']));assert e['source']=='OWN_SUBPROCESS_WAIT'and e['seconds']==c['seconds']
  else:assert c['source']=='OBSERVED_SUPERVISOR_WALL_NATIVE_EXIT_UNKNOWN'
  if c['lane']==base['lane']:
   base['already_used_seconds']+=c['seconds'];base['remaining_seconds']-=c['seconds'];base['charged_sources'].append(pin(f))
 assert base['remaining_seconds']>0;return base

def patched_validator():
 source=Q/'time_budget.py';raw=source.read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef)and n.name=='validate');text=ast.get_source_segment(raw,node);assert text.count('1<<30')==2;new=text.replace('1<<30','2<<30');assert new.replace('2<<30','1<<30')==text
 T=load(source,'_profile_original_time_helpers');ns=dict(vars(T));exec(compile(new,str(source)+':resource2GiB_only','exec'),ns);return ns['validate']

def bound():
 cfg,p,l=config();ns,view,holder,proof=OLD.bound('partial69')
 ns['H']=scope();ns['TASK']=p['task'];ns['selection']=selection;ns['guard']=A.frozen_guard(budget(p));oldload=ns['load'];S=G/'technical_recursive_source_sink_candidate_v1'
 def original_full77_loader(path,name):
  if Path(path)in [S/'sink.py',S/'adapter.py']:return load(path,'_profile_full77_original_'+Path(path).stem)
  return oldload(path,name)
 ns['load']=original_full77_loader
 # Cold admission must match supervisor2GiB, arithmetic bytecode is unchanged.
 f=ns['storage'];const=list(f.__code__.co_consts);assert sum(type(v)is int and v==1<<30 for v in const)==1,'EXACT_ONE_COLD_RSS_RESOURCE_CONSTANT'
 code=f.__code__.replace(co_consts=tuple((2<<30)if type(v)is int and v==1<<30 else v for v in const));assert code.co_code==f.__code__.co_code and code.co_names==f.__code__.co_names
 ns['storage']=FunctionType(code,ns,f.__name__,f.__defaults__,f.__closure__)
 return ns,p,dict(full77_original_adapter=True,no_partial_gate_or_source_inheritance=True,math_bytecode_unchanged=True,cold_one_resource_constant_only=True,profile=cfg['resource_profile'])

def make_phase():
 source=Q/'run.py';raw=source.read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef)and n.name=='phase');hits=[]
 class Resource(ast.NodeTransformer):
  def visit_Constant(self,n):
   if n.value=='cap=1<<30':hits.append('tree_rss');return ast.copy_location(ast.Constant('cap=2<<30'),n)
   if n.value=='if rss>cap or OUTPUT_BYTES()>256<<20 or time.monotonic()-start>PHASE_TIMEOUT_SECONDS or log.tell()>16*(1<<20):':hits.append('year_output');return ast.copy_location(ast.Constant('if rss>cap or OUTPUT_BYTES()>1<<30 or time.monotonic()-start>PHASE_TIMEOUT_SECONDS or log.tell()>16*(1<<20):'),n)
   return n
 node=Resource().visit(node);assert hits==['tree_rss','year_output'];ast.fix_missing_locations(node)
 facade=SimpleNamespace(**vars(B));facade.H=H;facade.total_bytes=total_bytes;facade.annual_guard=guard;T=load(Q/'time_budget.py','_profile_phase_time_helpers');ns=dict(Path=Path,ast=ast,time=__import__('time'),H=H,G=G,api=facade,time_budget=SimpleNamespace(remaining=remaining,number=T.number));exec(compile(ast.Module(body=[node],type_ignores=[]),str(source)+':profile_resources_only','exec'),ns);return ns['phase']

def native(kind,name):
 _,p,l=config();d=scope()/'native'/p['task'];a=doc(d/(kind+'.launch.json'));e=doc(d/(kind+'.exit.json'));r=doc(scope()/name);allocation=doc(d/(kind+'.time_budget.json'));argv=[str(G.parents[1]/'.venv-qlib/bin/python'),'-B','-u',str(scope()/'recover.py'),kind,p['task']];patched_validator()(a,e,argv,allocation);assert a['pid']==e['pid']==r['pid'];return dict(launch=pin(d/(kind+'.launch.json')),exit=pin(d/(kind+'.exit.json')),result=pin(scope()/name))
