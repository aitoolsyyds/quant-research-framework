from pathlib import Path
from types import FunctionType,SimpleNamespace,ModuleType
import importlib.util,sys,json,ast,hashlib,shutil,time,subprocess
H=Path(__file__).resolve().parent;G=H.parent;P=G/'technical_ns2_production_candidate_v3';OLD=P/'scopes/bucket_27/2025/ns1';FROOT=G/'technical_recursive77_full_profile2g_v1'
def load(p,n):
 s=importlib.util.spec_from_file_location(n,p);m=importlib.util.module_from_spec(s);sys.modules[n]=m;s.loader.exec_module(m);return m
F=load(FROOT/'api.py','_accepted_profile2g_api_for2025');pin,checked,doc,save=F.pin,F.checked,F.doc,F.save

def config():
 p=doc(H/'PLAN.json');profile=doc(checked(p['profile']));l=profile['limits'];assert l['technical_process_tree_rss_bytes']==2<<30 and l['technical_year_output_bytes']==1<<30 and l['technical_threads']==2 and l['technical_block_active_bytes']==128<<20
 for r in p['source_pins']:checked(r)
 for k in ['prior_profile_exit','prior_profile_charge','prior_profile_release']:checked(p[k])
 newer=doc(p['prior_profile_exit']['path']);assert newer['pid']==14785 and newer['native_exit']==1 and newer['seconds']==p['prior_profile_compute001_seconds']
 e=doc(checked(p['prior_failed']));assert e['native_exit']==-15 and e['seconds']==p['prior_compute001_seconds']and e['source']=='OWN_SUBPROCESS_WAIT'
 return p,l

def release():
 for r in doc(H/'RELEASE.json')['pins']:checked(r)
 return config()

def output_bytes():
 files={str(f.resolve()):f.stat().st_size for root in [H,OLD/'runs/109467',G/'technical_109467_2025_profile2g_v1']for f in root.rglob('*')if f.is_file()and'__pycache__'not in f.parts};return sum(files.values())
def total_bytes(p):return output_bytes()
def guard(p):
 _,l=config();n=output_bytes();assert n<=l['technical_year_output_bytes']and shutil.disk_usage(H).free>=l['min_disk_free_bytes'];return n

def phase_plan(task,kind):
 assert(kind=='compute'and task in [f'109467_segment{i:03d}'for i in range(1,7)])or(kind=='check'and task=='109467'),'EXACT_ANNUAL_SEGMENT_OR_FINAL_CHECK'
 return dict(id='ORIGINAL_ANNUAL_'+task,task=task)
def remaining(scope,p,kind):
 plan,_=config();assert Path(scope)==H and p==phase_plan(p['task'],kind)
 lane='compute'if kind=='compute'else'check';used=(plan['prior_compute001_seconds']+plan['prior_profile_compute001_seconds'])if p['task']=='109467_segment001'else 0;sources=[plan['prior_failed'],plan['prior_profile_charge']]if used else[]
 for f in(H/'native'/p['task']).glob('*.time_charge.json'):
  c=doc(f);assert c['block']==p['id']and c['lane']==lane;binding=doc(checked(c['time_binding']));assert binding['release']==pin(H/'RELEASE.json')
  if c['native_exit']:
   e=doc(checked(c['native_exit']));assert e['source']=='OWN_SUBPROCESS_WAIT'and e['seconds']==c['seconds']
  else:assert c['source']=='OBSERVED_SUPERVISOR_WALL_NATIVE_EXIT_UNKNOWN'
  used+=c['seconds'];sources.append(pin(f))
 assert used<7200;return dict(original_block=p['id'],lane=lane,original_limit_seconds=7200.0,already_used_seconds=used,remaining_seconds=7200-used,charged_sources=sources,budget_unit='ORIGINAL_ANNUAL_COMPUTE_SEGMENT'if kind=='compute'else'ORIGINAL_ANNUAL_FINAL_CHECK')

def make_phase():
 fn=FunctionType(F.make_phase.__code__,F.make_phase.__globals__|dict(H=H,remaining=remaining,total_bytes=total_bytes,guard=guard),F.make_phase.__name__,F.make_phase.__defaults__,F.make_phase.__closure__);return fn()

def bound():
 p,l=config();production=load(P/'production.py','_profile2025_original_production');adapter=production.binding(OLD);values=adapter.basis(109467);annual,entry,book,base,req,spec,oracle,targets=values
 assert req==doc(OLD/'requests/109467.json')and len(targets[109467])==250 and sum(r['key'][1]=='SHARADAR:109467'for r in oracle['expected_rows']+oracle['stc_expected_rows'])==16
 effective=req|dict(rss_cap=l['technical_process_tree_rss_bytes'],output_cap=l['technical_year_output_bytes'],disk_reserve=l['min_disk_free_bytes']);assert{k for k in req if req[k]!=effective[k]}=={'rss_cap','output_cap','disk_reserve'}
 private=ModuleType('_profile2025_original_annual');private.__dict__.update(vars(annual));private.run=FunctionType(annual.run.__code__,private.__dict__,annual.run.__name__,annual.run.__defaults__,annual.run.__closure__);private.run.__kwdefaults__=dict(annual.run.__kwdefaults__)
 import inspect;assert inspect.signature(private.run)==inspect.signature(annual.run),'EXACT_ORIGINAL_ANNUAL_CALL_SIGNATURE'
 assert private.run.__code__==annual.run.__code__
 ns=vars(adapter)|dict(HERE=H,basis=lambda native:(private,entry,book,base,effective,spec,oracle,targets))
 compute=FunctionType(adapter.compute.__code__,ns,adapter.compute.__name__,adapter.compute.__defaults__,adapter.compute.__closure__);check=FunctionType(adapter.check.__code__,ns,adapter.check.__name__,adapter.check.__defaults__,adapter.check.__closure__);check.__kwdefaults__=adapter.check.__kwdefaults__
 return compute,check,effective,oracle,targets

def prepare_checkpoint():
 p,l=config();assert not(H/'runs').exists();source=OLD/'runs/109467';out=H/'runs/109467';folder=out/'109467';folder.mkdir(parents=True);shutil.copyfile(source/'SCOPE.json',out/'SCOPE.json')
 for name in ['source_frame/window_manifest.json','source_frame/window.parquet','source_frame/BOUNDARY.json','coordinate_window.parquet']:
  dest=folder/name;dest.parent.mkdir(parents=True,exist_ok=True);shutil.copyfile(source/'109467'/name,dest);assert pin(dest)['sha256']==pin(source/'109467'/name)['sha256']
 return save(H/'INPUT_REUSE.json',dict(status='EXACT_OLD_CHECKPOINT_COPY_NO_QUOTE_REPREPARE_NOT_FACTOR',old_scope=pin(source/'SCOPE.json'),new_scope=pin(out/'SCOPE.json'),files=[pin(f)for f in folder.rglob('*')if f.is_file()],source_rows=7044,prior_factor_commits=0))

def native(task,kind,result):
 a=doc(H/'native'/task/(kind+'.launch.json'));e=doc(H/'native'/task/(kind+'.exit.json'));allocation=doc(H/'native'/task/(kind+'.time_budget.json'));argv=[str(G.parents[1]/'.venv-qlib/bin/python'),'-B','-u',str(H/'recover.py'),kind,task];F.patched_validator()(a,e,argv,allocation);assert result['pid']==e['pid'];return dict(launch=pin(H/'native'/task/(kind+'.launch.json')),exit=pin(H/'native'/task/(kind+'.exit.json')))
