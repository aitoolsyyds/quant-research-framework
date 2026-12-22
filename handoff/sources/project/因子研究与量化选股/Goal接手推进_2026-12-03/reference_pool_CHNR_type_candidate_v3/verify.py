"""Exact allowlisted source-position/enum recheck of immutable v2 sparse records."""
from pathlib import Path
from collections import Counter
from datetime import datetime
import gzip,json,sys,hashlib
import numpy as np
H=Path(__file__).resolve().parent;V=H.parent/'reference_pool_CHNR_type_candidate_v2';sys.path.insert(0,str(V))
import adapter as A
from check import oracle

def save(name,value):A.save(H/name,value)
def read(ref):return A.doc(A.checked(ref))
def strict_pin(ref,expected):
 assert set(ref)=={'path','bytes','sha256'}and ref==expected,'UNEXPECTED_OR_SELF_CONSISTENT_SOURCE_SUBSTITUTION'

def pin_registry():
 manifest=A.doc(H/'INPUT_PINS.json')
 for r in manifest['pins']:A.checked(r)
 ready=read(manifest['v2_ready']);release=read(ready['release'])
 for r in release['files']:A.checked(r)
 source=read(ready['source']);allow={r['path']:r for r in source['pins']};assert len(allow)==len(source['pins'])
 return ready,allow

def allowed(ref,allow):
 assert ref['path']in allow,'SOURCE_NOT_IN_EXACT_V2_ALLOWLIST'
 strict_pin(ref,allow[ref['path']]);A.checked(ref);return Path(ref['path'])

def enum_checked(enum):
 assert isinstance(enum,dict)and enum and all(isinstance(k,str)and type(v)is int and 0<=v<=255 for k,v in enum.items()),'INVALID_REASON_ENUM_SCHEMA'
 assert len(set(enum.values()))==len(enum),'DUPLICATE_REASON_CODE'
 assert 'ELIGIBLE_VENDOR_RECONSTRUCTION'in enum and'UNKNOWN_FOREIGN_CERTIFICATE_TYPE'in enum
 return enum

def expected_metadata(allow):
 qp=A.pin(A.Q/'READY.json');q=A.doc(allowed(qp,allow));axisref=A.pin(A.Q/'axis.npz');axispath=allowed(axisref,allow)
 with np.load(axispath,allow_pickle=False)as a:
  native=a['native'].copy();assert len(native)==21052 and len(set(native.tolist()))==21052;c=np.flatnonzero(native==119247);assert len(c)==1;col=int(c[0])
 expected={};sources={}
 for key,v in q['nodes'].items():
  part=v['part'];ref=A.pin(A.Q/part/'raster.npz');allowed(ref,allow);commitref=A.pin(A.Q/part/'COMMIT.json');commit= A.doc(allowed(commitref,allow));decl=commit['raster'];assert set(decl)in[{'bytes','sha256'},{'path','bytes','sha256'}]and all(ref[k]==z for k,z in decl.items())
  enum=enum_checked(commit['reason_codes']);expected[('nodes',key)]=dict(node=v['node'],raster=ref,row=v['index'],column=col,axis=axisref,enum=enum,enum_source=commitref)
  sources[ref['path']]=dict(ref=ref,kind='nodes',native=native,col=col)
 for year in range(2010,2026):
  scopepath=A.G/'technical_full_history_scope_v1'/f'{year}.json';scope=A.doc(allowed(A.pin(scopepath),allow));ip=scope['qualification_index'];idx=A.doc(allowed(ip,allow));ref=scope['qualification_array'];allowed(ref,allow)
  with np.load(ref['path'],allow_pickle=False)as a:
   n=a['native'].copy();assert np.array_equal(n,native);cols=np.flatnonzero(n==119247);assert len(cols)==1;c=int(cols[0])
  for row,appointment in enumerate(idx['appointments']):
   node=appointment['qualification_node'];key=('daily',node['key']);assert key not in expected;enum=enum_checked(idx['reason_codes_by_decision_date'][node['date_key']]);expected[key]=dict(node=node,raster=ref,row=row,column=c,index=ip,observation=appointment['observation_session'],enum=enum,enum_source=ip)
  sources[ref['path']]=dict(ref=ref,kind='daily',native=native,col=c)
 assert Counter(k[0]for k in expected)=={'nodes':456,'daily':4024};assert Counter(k[1].split(':')[0]for k in expected)=={'DELAYED':192,'HISTORY':264,'DAY':4024}
 return expected,sources

def selected_sources(sources,allow):
 slim={};monthly_schema={'state','reason','exchange_line','sic_line','life_line','keys'};daily_schema={'native','master_line','state','reason','life_line','exchange_line','sic_line','transition_packbits','venue_flags','venue_basis','date'}
 for path,s in sources.items():
  with np.load(allowed(s['ref'],allow),allow_pickle=False)as a:
   assert set(a.files)==(monthly_schema if s['kind']=='nodes'else daily_schema),'UNEXPECTED_SOURCE_ARRAY_SCHEMA'
   state=a['state'];reason=a['reason'];assert state.ndim==reason.ndim==2 and state.shape==reason.shape and state.shape[1]==21052
   assert state.dtype==reason.dtype==np.dtype('uint8')and set(np.unique(state))<=set([0,1,2]);c=s['col']
   if s['kind']=='daily':assert np.array_equal(a['native'],s['native'])
   labels=a['keys'if s['kind']=='nodes'else'date'].copy();assert len(labels)==state.shape[0]
   slim[path]=dict(state=state[:,c].copy(),reason=reason[:,c].copy(),labels=labels)
 return slim

BASE={'clock_reason','new','new_state','node','old','old_state','roster_consumable','source_index','source_native_column','source_raster','type_evidence'}
def record_check(v,role,e,source,ctx,raw):
 wanted=BASE|({'source_axis'}if role=='nodes'else{'observation','source_index_pin'});assert set(v)==wanted,'UNEXPECTED_DIFFERENCE_RECORD_SCHEMA'
 assert v['node']==e['node'],'NODE_KEY_DATE_OR_METADATA_SUBSTITUTION';strict_pin(v['source_raster'],e['raster'])
 assert type(v['source_index'])is int and v['source_index']==e['row']and type(v['source_native_column'])is int and v['source_native_column']==e['column'],'SOURCE_POSITION_SUBSTITUTION'
 if role=='nodes':strict_pin(v['source_axis'],e['axis']);assert str(source['labels'][e['row']])==v['node']['key']
 else:strict_pin(v['source_index_pin'],e['index']);assert v['observation']==e['observation'];assert str(source['labels'][e['row']])==v['node']['date_key']
 assert set(v['old'])==set(v['new'])==set(ctx['original'].query_at.__func__.__globals__['OUTPUT_COLUMNS']),'FRAME_FIELD_SCHEMA_CHANGED'
 for r in [v['old'],v['new']]:assert r['permaticker']==119247 and r['security_id']=='SHARADAR:119247'and r['ticker_canonical']=='CHNR'and r['decision_date']==e['node']['date_key']
 old,oldwhy=oracle(raw,ctx['original'],e['node']['date_key'],None);new,newwhy=oracle(raw,ctx['original'],e['node']['date_key'],ctx['evidence']);enum=e['enum'];old_reason=enum[oldwhy];new_reason=enum[newwhy]
 assert type(v['old_state'])is type(v['new_state'])is int and(v['old_state'],v['new_state'])==(old,new)
 assert int(source['state'][e['row']])==old==v['old_state'],'SOURCE_STATE_CODE_MISMATCH'
 assert int(source['reason'][e['row']])==old_reason,'SOURCE_REASON_INTEGER_OR_DATE_ENUM_MISMATCH'
 assert(v['old']['eligibility_reason'],v['new']['eligibility_reason'])==(oldwhy,newwhy)
 for r,state in [(v['old'],old),(v['new'],new)]:
  assert type(r['eligible'])is bool and type(r['eligibility_unknown'])is bool and(r['eligible'],r['eligibility_unknown'])==(state==1,state==2)
 unchanged=set(v['old'])-{'eligible','eligibility_unknown','eligibility_reason','paired_subset_eligible'};assert all(v['old'][k]==v['new'][k]for k in unchanged)
 node=e['node'];known=node['known_at_model'];assert known is not None and datetime.fromisoformat(known)<=datetime.fromisoformat(node['asof_at']);assert v['clock_reason']is None and v['roster_consumable']is True
 assert v['type_evidence']==ctx['evidence'];assert v['new']['category_snapshot']=='ADR Common Stock'and v['new']['strict_known_at_proven']is False
 # New integer reason is not present in v2 records; this verified companion
 # binds it explicitly to the original per-date or COMMIT enum, not a global code.
 return dict(role=role,key=node['key'],date_key=node['date_key'],source_raster=e['raster'],source_index=e['row'],source_native_column=e['column'],enum_source=e['enum_source'],old_state_code=old,new_state_code=new,old_reason_code=old_reason,new_reason_code=new_reason,old_reason=oldwhy,new_reason=newwhy)

def expected_key(v,role,expected,seen):
 key=(role,v['node']['key'])
 assert key in expected and key not in seen,'UNEXPECTED_OR_DUPLICATE_NODE_KEY'
 return key

def run():
 ready,allow=pin_registry();expected,sources=expected_metadata(allow);slim=selected_sources(sources,allow);ctx=A.setup([v['node']for v in expected.values()]);raw,=[r for r in ctx['original'].master if int(r['permaticker'])==119247]
 differ=read(ready['difference']);seen=set();counts=Counter()
 with gzip.open(H/'INTEGER_PATCHES.jsonl.gz','xt',encoding='utf-8')as out:
  for role in ['nodes','daily']:
   with gzip.open(A.checked(differ[role]),'rt')as f:
    for line,s in enumerate(f,1):
     v=json.loads(s);key=expected_key(v,role,expected,seen);e=expected[key]
     patch=record_check(v,role,e,slim[e['raster']['path']],ctx,raw);patch['candidate_record']=dict(artifact=differ[role],line=line);out.write(json.dumps(patch,ensure_ascii=False,allow_nan=False)+'\n');seen.add(key);counts[role]+=1
 assert seen==set(expected),'EXACT_EXPECTED_NODE_SET_INCOMPLETE'
 # Read the companion back and independently decode its new integer fields.
 reread=set()
 with gzip.open(H/'INTEGER_PATCHES.jsonl.gz','rt')as f:
  for line in f:
   p=json.loads(line);k=(p['role'],p['key']);assert k not in reread;e=expected[k];assert e['enum'][p['new_reason']]==p['new_reason_code']and e['enum'][p['old_reason']]==p['old_reason_code'];assert p['new_state_code']==1 and p['old_state_code']==2;reread.add(k)
 assert reread==set(expected)
 save('ROOTCHECK.json',dict(status='PASS_EXACT_ALLOWED_SOURCE_POSITIONS_ENUMS_AND_FULL_NODE_SET_V3',v2_ready=A.pin(V/'READY.json'),v2_candidate=ready['difference'],integer_patches=A.pin(H/'INTEGER_PATCHES.jsonl.gz'),exact_set_counts=dict(counts),source_arrays=len(slim),prepared_raw_fact_truth_table_reused=True,original_csv_reaudit=False,complete_provider_recalculation_count=0,factor_arithmetic=0,qualification_deployed=False,formal_credit=0))
 print('PASS4480 exact source positions/date enums/key metadata;integer companion readback;no re-produce')
if __name__=='__main__':run()
