"""Exact two-date original compute binding; static preparation only until Root dispatch."""
from pathlib import Path
from types import FunctionType
import importlib.util,json,sys,os
H=Path(__file__).resolve().parent;G=H.parent;Q=G/'technical_recursive77_block_queue_v1'
def load(path,name):
 s=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m
B=load(Q/'api.py','_two_endpoint_frozen_queue_api');pin,checked,doc=B.pin,B.checked,B.doc
RAW_CAP=32<<20;OTHER_CAP=8<<20;EXTRA_CAP=40<<20

def plan():return doc(H/'PLAN.json')
def original():
 r=plan()['original_scope'];p=doc(checked(r['source_scope_plan']));assert B.A.canonical(p)==r['full_record_canonical_sha256'];return p,r

def view():
 full,row=original();days=plan()['days'];assert len(days)==2 and days==full['days'][:2]and days==sorted(days,reverse=True);p=full|dict(days=days,keys=214,task=full['task']+'.pair.'+'_'.join(d.replace('-','')for d in days),original_gold_keys=[k for k in full['original_gold_keys']if k[0]in days]);return p,row

def budget(p):
 old=B.budget(p);return B.A.A.BudgetMetadata(p['id'],old.master_pin,old.roots+(H,),old.adopted_payloads,old.output_cap,old.disk_reserve)
def sizes(root):
 total=raw=0
 if not Path(root).exists():return raw,total
 for f in Path(root).rglob('*'):
  try:
   if f.is_file()and'__pycache__'not in f.parts:
    n=f.stat().st_size;total+=n
    if 'canonical'in f.parts and(f.name.endswith('.jsonl.gz')or f.name.startswith('.pending_')):raw+=n
  except FileNotFoundError:pass
 return raw,total

def frozen_guard(p):
 snapshot=budget(p)
 def guard(ignored):
  assert ignored['id']==p['id'];raw,total=sizes(H);assert raw<=RAW_CAP and total-raw<=OTHER_CAP and total<=EXTRA_CAP,'PAIR_RAW_OR_OTHER_PHYSICAL_CAP';return B.A.A.stat_budget(snapshot)
 return guard

def dispatch():
 d=doc(H/'ROOT_DISPATCH.json');assert d['status']=='ROOT_SELECTED_TWO_UNCOMPUTED_ENDPOINT_TRIAL'and d['release']==pin(H/'RELEASE.json')and d['plan']==pin(H/'PLAN.json')and d['days']==plan()['days'];return d

def bound(require_dispatch=False):
 full,row=original();p,_=view()
 def selection(kind,actual):
  assert actual==p and kind=='compute';dispatch()
 # Both endpoint calls execute inside the SAME original compute using_reuse context.
 fn=FunctionType(B.bound.__code__,B.bound.__globals__|dict(scope=lambda *a,**k:(full,row),view=lambda *a,**k:(p,row),budget=budget,selection=selection),B.bound.__name__,B.bound.__defaults__,B.bound.__closure__)
 ns,proof=fn(H/'scope',False);ns['TASK']=p['task'];ns['guard']=frozen_guard(p);ns['selection']=selection
 if require_dispatch:dispatch()
 proof['two_endpoint']=dict(days=p['days'],keys=214,full107_each=True,original_single_using_reuse_body=True,full_seed_and_window_unchanged=True,all_inputs_unchanged=True,not_durable_cross_process_cache=True)
 return ns,proof,p

def unattempted():
 p,row=original();roots=[Q/'scopes'/p['id'],B.R/'scopes'/p['id'],B.A.V1/'scopes'/p['id'],G/'technical_recursive77_remaining_queue_v2/scopes'/p['id']];found=[]
 for root in roots:
  for label in['native','canonical','stored']:
   base=root/label
   if base.exists()and any(base.iterdir()):found.append(str(base))
  for day in plan()['days']:
   base=root/'days'/day
   for label in['native','canonical','stored']:
    if(base/label).exists()and any((base/label).iterdir()):found.append(str(base/label))
 oldowners=[G/f'technical_27_2024_firstblock_execution_v{n}/runs/109467/109467'/f"block_{p['offset']:03d}"for n in[1,2,3]]+[G/'technical_ns2_production_candidate_v3/scopes/bucket_27/2024/ns1/runs/109467/109467'/f"block_{p['offset']:03d}"]
 found += [str(path)for path in oldowners if path.exists()]
 return found

def readiness():
 p,_=view();base=B.total_bytes(p);raw,total=sizes(H);headroom=(256<<20)-base;prior=Q/'scopes/block_240/BLOCK_ACCEPTED.json';record=dict(status='STATIC_RESOURCE_AND_OWNERSHIP_ADMISSION_NOT_EXECUTION',days=p['days'],keys=214,original_scope_keys=original()[0]['keys'],pair_gold_count=len(p['original_gold_keys']),original_block_gold_count=len(original()[0]['original_gold_keys']),current_year_bytes=base,additional_candidate_bytes_now=total,required_extra_reserve_bytes=EXTRA_CAP,raw_hard_cap=RAW_CAP,other_durable_and_materialization_hard_cap=OTHER_CAP,headroom_bytes=headroom,prior_block240_complete=prior.exists(),conflicting_existing_artifacts=unattempted(),root_dispatch_present=(H/'ROOT_DISPATCH.json').exists(),rss_test_still_required=True,operator_speedup_proved=False)
 record['capacity_available_now']=headroom>=EXTRA_CAP+total;record['eligible_to_start_now']=bool(record['prior_block240_complete']and not record['conflicting_existing_artifacts']and record['capacity_available_now']and record['root_dispatch_present']);return record
