"""NS2 role adapter for original cross26 input rows only; no technical factor math."""
from pathlib import Path
import ast,importlib.util,json,sys
H=Path(__file__).resolve().parent;G=H.parent;P=G/'cross26_remaining_years_preparation_v1';SOURCE=G.parent/'本地自动流水线_2026-12-03/other39_cross26';NS2=G/'technical_ns2_adapter_candidate_v1';IDS={641563,641950}
def load(path,name):
 spec=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(spec);sys.modules[name]=m;spec.loader.exec_module(m);return m
def role_context():
 module=load(NS2/'context.py','_cross26_original_ns2_role_context');ctx=module.Context.real();ctx.adopt(module.pin(NS2/'ROOT_PROFILE_ADOPTION.json'));ctx.require_execution();return ctx

def native_rows(ctx,rows,native,end,frames,clipped):
 if native not in IDS:
  assert all(r['source_namespace_id']==1 and r['native_security_id']==native for r in rows),'NS1_ROLE_NOT_EXPANDED';return
 ctx.require_execution();ctx.qa(rows,native,end)
 windows=clipped[str(native)]['windows'];expected={(w['path'],w['cache_row_group'])for w in windows if w['day_start']<=end};assert expected<=frames.used and len(expected)==len(windows),'NS2_ACTUAL_HASH_VERIFIED_COMPLETE_WINDOWS'
 assert all(r['source_namespace_id']==2 and r['native_security_id']==native for r in rows),'DO_NOT_MERGE_NS_IDENTITIES'

def row_namespace(raw,native):
 return raw['native_security_id']==native and raw['source_namespace_id']==(2 if native in IDS else 1)

def sources(year):
 """Exact original prepare AST sites; quote_leaf/fieldquality/clock/body retained."""
 assert year in ['2024','2025'];raw=(SOURCE/'prepare.py').read_text();result={};edits=[]
 for name in ['geometry','prepare']:
  n=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef)and n.name==name);code=ast.get_source_segment(raw,n)
  changes=[('wanted=(refstate==1).any(axis=0)|((outstate==1)&(axis%64==scope["bucket"])).any(axis=0)','wanted=(refstate==1).any(axis=0)|(outstate==1).any(axis=0)')]if name=='geometry'else [('values=array("values","<f8",shape,0)','values=array("values","<f8",shape,np.nan)'),('for raw in f.native(p,upper):','rows=f.native(p,upper)\n                NS2_VALIDATE_NATIVE(rows,p,upper,f,clipped)\n                for raw in rows:'),('raw["source_namespace_id"]==1','NS2_ROW_NAMESPACE(raw,p)')]
  if name=='prepare':changes.append(('for a in (values,states,ordinals):a.flush()','NS2_STAMP_UNVERIFIED(r,calendar,selected,values,states,ordinals)\n    for a in (values,states,ordinals):a.flush()'))
  if name=='prepare'and year=='2024':changes.append(('upper=r["scope"]["last"]; lower=calendar[0]["period_id"]','upper=calendar[-1]["period_id"]; lower=calendar[0]["period_id"]'))
  if name=='prepare'and year=='2025':changes.append(('for a in (values,states,ordinals):a.flush()','last=CALENDAR_BOUNDARY(r,calendar)\n    STAMP_CALENDAR_ONLY(values,states,ordinals,last)\n    for a in (values,states,ordinals):a.flush()'))
  for old,new in changes:assert code.count(old)==1;code=code.replace(old,new);edits.append(dict(function=name,old=old,new=new))
  compile(code,str(SOURCE/'prepare.py')+':ns2_role_only','exec');result[name]=code
 assert ('upper=r["scope"]["last"]'if year=='2025'else'upper=calendar[-1]["period_id"]')in result['prepare'];return result,edits

def context(own):
 for ref in json.loads((H/'RELEASE.json').read_bytes())['pins']:
  p=Path(ref['path']);assert pin(p)==ref,'CODE_METADATA_PIN_DRIFT'
 for ref in json.loads((own/'SCOPE_RELEASE.json').read_bytes())['pins']:assert pin(Path(ref['path']))==ref
 r=json.loads((own/'REQUEST.json').read_bytes());b=json.loads((own/'INPUT_BINDING.json').read_bytes());binding=json.loads((H/'SOURCE_BINDING.json').read_bytes());assert r['scope']['year']in ['2024','2025']and r['ns2_source_binding']==pin(H/'SOURCE_BINDING.json')and r['caps']['output_bytes']==256*(1<<20);assert binding['profile_adoption']==pin(NS2/'ROOT_PROFILE_ADOPTION.json');return r,b

def pin(p):
 import hashlib
 p=Path(p).resolve();b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def prepare_inputs(own,permit_real=False):
 assert permit_real is True,'ROOT_EXPLICIT_NATIVE_INPUT_STAGE_ONLY';r,b=context(own);ctx=role_context();sys.path.insert(0,str(SOURCE));original=load(SOURCE/'prepare.py','_original_ns2_cross26_prepare');ns=vars(original).copy();witnesses=[]
 def validate(rows,p,end,f,clipped):
  native_rows(ctx,rows,p,end,f,clipped)
  if p in IDS:witnesses.append(dict(native=p,namespace=2,actual_read_end=end,rows=len(rows),locators=[ctxmod.ns2_locator(row)for row in rows],frame_windows=clipped[str(p)]['windows']))
 ctxmod=load(NS2/'context.py','_cross26_ns2_locator_only');ns['NS2_VALIDATE_NATIVE']=validate;ns['NS2_ROW_NAMESPACE']=row_namespace;ns['NS2_STAMP_UNVERIFIED']=stamp_unverified
 if r['scope']['year']=='2025':
  cal=load(G/'cross26_2025_calendar_only_candidate_v1/adapter.py','_frozen_terminal_role');ns['CALENDAR_BOUNDARY']=cal.boundary;ns['STAMP_CALENDAR_ONLY']=cal.stamp_calendar_only
 source,edits=sources(r['scope']['year'])
 for name in ['geometry','prepare']:exec(compile(source[name],str(SOURCE/'prepare.py')+':ns2_only','exec'),ns)
 # Original CAPS except previously explicit256MiBoutput; preparation limits unchanged.
 ns['CAPS']=dict(ns['CAPS'],output_bytes=r['caps']['output_bytes']);result=ns['prepare'](r,own/'shared_market',pin(own/'REQUEST.json'),permit_real=True)
 with(own/'SOURCE_ROLE_QA.json').open('x')as f:json.dump(dict(status='ACTUAL_NS2_RICHFRAME_ROLE_CLOCK_NULL_QUALITY_PREFIX_QA_NOT_FACTOR_PASS',request=pin(own/'REQUEST.json'),capsule=result,source_binding=pin(H/'SOURCE_BINDING.json'),witnesses=witnesses,effects=False),f,indent=2)
 return result

def verify_prepared(own,launch_ref,exit_ref):
 import numpy as np
 r,b=context(own);launch=json.loads(Path(launch_ref['path']).read_bytes());exit=json.loads(Path(exit_ref['path']).read_bytes());assert pin(launch_ref['path'])==launch_ref and pin(exit_ref['path'])==exit_ref;assert exit['source']=='OWN_SUBPROCESS_WAIT'and exit['native_exit']==0 and exit['reason']is None and exit['pid']==launch['pid']and exit['identity']==launch['identity']and exit['peak_sampled_rss']<=1<<30
 cpref=pin(own/'shared_market/INPUT_READY.json');cp=json.loads(Path(cpref['path']).read_bytes());assert cp['request']==pin(own/'REQUEST.json')and cp['model']==r['input']and cp['shape']==b['shape']and cp['native_columns']==b['native_columns'];planned={p['path']:p for row in b['readset']for p in row['parts']};assert {p['path']:p for p in cp['read_ledger']}==planned and len(cp['read_ledger'])==len(planned)
 arrays={}
 for f in cp['files']:assert pin(f['path'])==f;arrays[Path(f['path']).stem]=np.load(f['path'],mmap_mode='r',allow_pickle=False)
 v,s,o=arrays['values'],arrays['states'],arrays['source_ordinals'];assert v.shape==s.shape==tuple(b['shape'])and o.shape==tuple(b['shape'][:2])and v.dtype==np.dtype('<f8')and s.dtype==np.dtype('u1')and o.dtype==np.dtype('<i8')
 verify_arrays(r,b,v,s,o)
 proof=json.loads((own/'SOURCE_ROLE_QA.json').read_bytes());assert proof['capsule']==cpref and proof['request']==pin(own/'REQUEST.json')and proof['source_binding']==pin(H/'SOURCE_BINDING.json');assert {x['native']for x in proof['witnesses']}==IDS
 record=dict(status='REAL_CROSS26_NS2_INPUT_BINDING_FULLARRAY_ROLE_QA_NOT_FACTOR_PASS',capsule=cpref,source_role_qa=pin(own/'SOURCE_ROLE_QA.json'),prepare_launch=launch_ref,prepare_exit=exit_ref,keys=0,effects=False)
 with(own/'INPUT_QA.json').open('x')as f:json.dump(record,f,indent=2)
 return record

FIRST_COMMON={641563:'2024-05-13',641950:'2024-07-17'}
def stamp_unverified(r,calendar,selected,values,states,ordinals):
 for native,first in FIRST_COMMON.items():
  i=selected[native];slots=[j for j,c in enumerate(calendar)if c['period_id']<first]
  assert (states[i,slots,:]==0).all()and (ordinals[i,slots]==-1).all(),'PRECOMMON_NO_CERTIFIED_SOURCE_ROWS'
  states[i,slots,:]=7 # Existing unknown clock code, interpreted with exact NS2 role witness.

def verify_arrays(r,b,v,s,o):
 import numpy as np
 calendar=json.loads(Path(r['input']['calendar']['path']).read_bytes())['calendar'];axis=np.load(r['input']['reference_mask']['path'],allow_pickle=False)['native'];rows={int(axis[c]):i for i,c in enumerate(b['native_columns'])};unknown=np.zeros(o.shape,dtype=bool)
 for n,first in FIRST_COMMON.items():unknown[rows[n],:]=np.asarray([c['period_id']<first for c in calendar])
 end=len(calendar)
 if r['scope']['year']=='2025':
  cal=load(G/'cross26_2025_calendar_only_candidate_v1/adapter.py','_cross26_ns2_terminal_boundary');last=cal.boundary(r,calendar);end=last+1;assert (s[:,end:,:]==255).all()and(o[:,end:]==-2).all()and np.isnan(v[:,end:,:]).all()
 prefix=s[:,:end,:];values=v[:,:end,:];ordinals=o[:,:end];u=unknown[:,:end];assert np.isin(prefix,range(8)).all()and(ordinals>=-1).all();assert (prefix[u]==7).all()and(ordinals[u]==-1).all()and np.isnan(values[u]).all();normal=~u;assert np.array_equal((prefix[normal]!=0).all(axis=1),ordinals[normal]>=0)and np.array_equal((prefix[normal]!=0).any(axis=1),ordinals[normal]>=0);assert np.isfinite(values[prefix==1]).all()and np.isnan(values[prefix!=1]).all()

def market_class(original,request,calendar):
 """Exact input roles only; original cross26 formula/runtime untouched."""
 last=next(i for i,c in enumerate(calendar)if c['period_id']==request['scope']['last'])
 class RoleMarket(original):
  def for_dates(self,cal):
   assert cal==calendar
   base=super().for_dates(cal)
   def leaf(p,t,f):
    if request['scope']['year']=='2025'and t>last:raise ValueError('CALENDAR_ONLY_SLOT_IS_NOT_A_MARKET_OBSERVATION')
    native=int(p.split(':')[1])
    if native in FIRST_COMMON and cal[t]['period_id']<FIRST_COMMON[native]:return None,'PRE_SNAPSHOT_HISTORY_NOT_VERIFIED',cal[t]['input_ready_at'],['NS2_UNVERIFIED_PRECOMMON',native,cal[t]['period_id'],request['ns2_source_binding']['sha256']]
    return base(p,t,f)
   return leaf
 return RoleMarket

def oracle_source(text,year):
 old=' def get(self,p,t,f):\n';assert text.count(old)==1;guard='  if 0<=t<len(calendar) and p in {641563,641950} and calendar[t]["period_id"]<{641563:"2024-05-13",641950:"2024-07-17"}[p]:self.held.add("PRE_SNAPSHOT_HISTORY_NOT_VERIFIED");return None\n';text=text.replace(old,old+guard)
 if year=='2025':text=load(G/'cross26_2025_calendar_only_candidate_v1/adapter.py','_ns2_independent_calendar_guard').oracle_guard_source(text)
 compile(text,'original_ns2_role_guarded_oracle','exec');return text
