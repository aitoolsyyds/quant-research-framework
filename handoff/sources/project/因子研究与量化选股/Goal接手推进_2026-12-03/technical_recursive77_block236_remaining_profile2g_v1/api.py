from pathlib import Path
from types import FunctionType,SimpleNamespace
import importlib.util,sys,ast,os
H=Path(__file__).resolve().parent;G=H.parent;FROOT=G/'technical_recursive77_full_profile2g_v1'
def load(p,n):
 s=importlib.util.spec_from_file_location(n,p);m=importlib.util.module_from_spec(s);sys.modules[n]=m;s.loader.exec_module(m);return m
F=load(FROOT/'api.py','_root_adopted_dec12_profile_api');B=F.B;Q=F.Q;A=F.A;pin,checked,doc,save=F.pin,F.checked,F.doc,F.save

def config():
 c=doc(H/'PLAN.json')
 for k in ['prior_single_day','prior_terminal','prior_api','prior_release','profile','root_prior_block','original_store','original_phase']:checked(c[k])
 root=doc(c['prior_single_day']['path']);assert root['status']=='ROOT_ORIGINAL_FULL77_SINGLE_DATE107_COMPUTE_AND_COLD_STRUCTURE_ACCEPTED_NOT_FULL_BLOCK'and root['scope']=='block236/2024-12-12'and root['keys']==107 and root['original_numeric_samples']==0
 F.native('compute','NUMERICAL_RESULT.json');F.native('storage','STORAGE_RESULT.json');_,old,l=F.config();full,_=B.scope(Path(c['original_block']),False);full=full|dict(rss_cap=2<<30,output_cap=1<<30,disk_reserve=40<<30)
 assert full['days']==c['all_days']and c['remaining_days']==full['days'][1:]and full['keys']==428 and full['original_gold_keys']==[]
 finite=doc(checked(full['finite_storage']));assert finite['keys']==836 and finite['days']==full['days']
 for r in c['chain']:checked(r)
 three=full|dict(days=c['remaining_days'],keys=321,task='recursive77.109467.block_236.remaining_three',original_gold_keys=[])
 merged=full|dict(task='recursive77.109467.block_236.complete428')
 return c,three,merged,l

def release():
 for r in doc(H/'RELEASE.json')['pins']:checked(r)
 return config()
def selection(kind,p):
 c,three,merged,l=release();r=doc(H/'EXECUTION_SELECTION.json');assert r['status']=='DELEGATED_ADOPTED_DEC12_REUSE_REMAINING3_FULL77_AND_BLOCK428'and r['release']==pin(H/'RELEASE.json')and r['prior_single_day']==c['prior_single_day']and r['profile']==c['profile']and p==(merged if kind=='merge'else three)

def numerical():return H/'numerical_three'
def merged_scope():return H/'block_236'
def budget(p):
 old=F.budget(p);return A.BudgetMetadata(old.scope_id,old.master_pin,old.roots+(H,),old.adopted_payloads,1<<30,40<<30)
def guard(p):return A.stat_budget(budget(p))
def total_bytes(p):return guard(p)

def remaining(scope,p,kind):
 assert Path(scope)==(merged_scope()if kind=='merge'else numerical())and p['id']=='block_236'
 base=F.remaining(F.scope(),p,'compute'if kind=='compute'else'storage')
 for f in H.glob('*/native/*/*.time_charge.json'):
  c=doc(f);bind=doc(checked(c['time_binding']));assert c['block']=='block_236'and bind['release']==pin(H/'RELEASE.json')and bind['lane']==c['lane']
  if c['native_exit']:
   e=doc(checked(c['native_exit']));assert e['source']=='OWN_SUBPROCESS_WAIT'and e['seconds']==c['seconds']
  else:assert c['source']=='OBSERVED_SUPERVISOR_WALL_NATIVE_EXIT_UNKNOWN'
  if c['lane']==base['lane']:base['already_used_seconds']+=c['seconds'];base['remaining_seconds']-=c['seconds'];base['charged_sources'].append(pin(f))
 assert base['remaining_seconds']>0;return base

def make_phase():
 fn=FunctionType(F.make_phase.__code__,F.make_phase.__globals__|dict(H=H,remaining=remaining,total_bytes=total_bytes,guard=guard),F.make_phase.__name__,F.make_phase.__defaults__,F.make_phase.__closure__);return fn()

def bound():
 c,p,full,l=config();ns,_,proof=F.bound();ns.update(H=numerical(),TASK=p['task'],selection=selection,guard=A.frozen_guard(budget(p)));return ns,p,proof

def native(kind,name):
 c,p,full,l=config();plan=full if kind=='merge'else p;scope=merged_scope()if kind=='merge'else numerical();d=scope/'native'/plan['task'];a=doc(d/(kind+'.launch.json'));e=doc(d/(kind+'.exit.json'));r=doc(scope/name);allocation=doc(d/(kind+'.time_budget.json'));argv=[str(G.parents[1]/'.venv-qlib/bin/python'),'-B','-u',str(scope/'recover.py'),kind,plan['task']];F.patched_validator()(a,e,argv,allocation);assert a['pid']==e['pid']==r['pid'];return dict(launch=pin(d/(kind+'.launch.json')),exit=pin(d/(kind+'.exit.json')),result=pin(scope/name))

def mixed_gate():
 c,p,full,l=config();native('compute','NUMERICAL_RESULT.json');native('storage','STORAGE_RESULT.json');old=doc(F.scope()/'NUMERICAL_RESULT.json');new=doc(numerical()/'NUMERICAL_RESULT.json');assert old['keys']==107 and new['keys']==321 and old['days'][0]['day']=='2024-12-12'and[doc(checked(x['receipt']))['day']for x in new['days']]==c['remaining_days']
 return dict(days=old['days']+new['days'])

def merge_function():
 original=Q/'storage.py';raw=original.read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef)and n.name=='store');source=ast.get_source_segment(raw,node);text=source;edits=[]
 def edit(a,b):
  nonlocal text
  assert text.count(a)==1,(a,text.count(a));text=text.replace(a,b);edits.append((a,b))
 begin=text.index(" api.selection('storage',p)");end=text.index(' chain=api.doc',begin);edit(text[begin:end]," api.selection('merge',p);made=MIXED_GATE();phase=None\n")
 edit("for ref in[record['receipt'],day['manifest']]:archive_refs[str(Path(ref['path']).relative_to(scope))]=ref", "for ref in[record['receipt'],day['manifest']]:\n   if Path(ref['path']).is_relative_to(scope):archive_refs[str(Path(ref['path']).relative_to(scope))]=ref")
 edit("source_compute=dict(launch=api.pin(phase/'compute.launch.json'),exit=api.pin(phase/'compute.exit.json'))",'source_compute=MIXED_SOURCE_CHAINS()')
 edit("assert len(p['days'])==1 and p['keys']==107","assert len(p['days'])==4 and p['keys']==428")
 reverse=text
 for a,b in reversed(edits):assert reverse.count(b)==1;reverse=reverse.replace(b,a)
 assert ast.dump(ast.parse(reverse),include_attributes=False)==ast.dump(ast.parse(source),include_attributes=False)
 facade=SimpleNamespace(**vars(B));facade.H=H;facade.selection=selection;facade.annual_guard=guard
 module=load(original,'_original_block_store_complete428')
 def chains():return dict(reused_dec12_root=config()[0]['prior_single_day'],reused_dec12_compute=F.native('compute','NUMERICAL_RESULT.json'),reused_dec12_cold=F.native('storage','STORAGE_RESULT.json'),new_three_compute=native('compute','NUMERICAL_RESULT.json'),new_three_cold=native('storage','STORAGE_RESULT.json'))
 ns=vars(module)|dict(api=facade,MIXED_GATE=mixed_gate,MIXED_SOURCE_CHAINS=chains);exec(compile(text,str(original)+':exact_mixed_admission_counts_only','exec'),ns);assert ns['store'].__globals__['api']is facade
 return ns['store'],facade

def merge():
 c,p,full,l=config();selection('merge',full);fn,facade=merge_function();r=fn(merged_scope(),full);assert r['keys']==428 and r['original_numeric_samples']==0
 cap=load(G/'technical_recursive77_remaining_queue_v1/capacity.py','_original_block236_capacity');audit=FunctionType(cap.audit.__code__,cap.audit.__globals__|dict(A=facade),cap.audit.__name__,cap.audit.__defaults__,cap.audit.__closure__);r['full_block_capacity']=audit(full,r,merged_scope());assert r['full_block_capacity']['full_block_keys']==1264
 return r|dict(real_reused_keys=107,newly_computed_keys=321,full_recursive_keys=428,single_native_compute428_claimed=False,old_finite836_not_recomputed=True,profile=c['profile'],formal_credit=0)
