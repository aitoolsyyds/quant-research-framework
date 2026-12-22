"""Append only verified native188005 to a new capsule, preserving old rows bit-for-bit."""
from pathlib import Path
from collections import Counter
from contextlib import ExitStack
from hashlib import sha256
import json,sys,math,struct,shutil
import numpy as np
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent;PIPE=GOAL.parent/'本地自动流水线_2026-12-03';OLD=GOAL/'cross26_first_production_v1'
NATIVE=188005;AXIS_COLUMN=16822;FIELDS=('open','high','low','close','volume')
CODES={'NO_OBSERVATION':0,'VALID':1,'SOURCE_NULL':2,'G2_PURPOSE_QUALITY':3,'PRICE_ROLE_DOMAIN':4,'NEXT_SESSION_ASSUMPTION_UNPROVED':5,'INPUT_AFTER_OWN_ASOF':6,'UNKNOWN_ASSUMED_CLOCK':7}

def need(ok,why):
 if not ok:raise ValueError(why)
def pin(p):
 p=Path(p);h=sha256();n=0
 with p.open('rb') as f:
  for chunk in iter(lambda:f.read(2**20),b''):h.update(chunk);n+=len(chunk)
 return dict(path=str(p),bytes=n,sha256=h.hexdigest())
def checked(ref):
 p=Path(ref['path']);need(pin(p)==ref,'PIN_DRIFT:'+str(p));return p
def load_module(ref,name):
 import importlib.util
 path=checked(ref);spec=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(spec);sys.modules[name]=m;spec.loader.exec_module(m);return m

def row_index(raw_rows,calendar,native=NATIVE):
 di={x['period_id']:i for i,x in enumerate(calendar)};need(len(di)==len(calendar),'UNIQUE_CALENDAR')
 found={};ordinals=set()
 for raw in raw_rows:
  need(raw['native_security_id']==native,'WRONG_NATIVE')
  need(raw['source_namespace_id']==1 and raw['published_at'] is raw['available_at'] is None and raw.get('origin','REAL')=='REAL','BASE_NAMESPACE_AND_UNKNOWN_ACTUAL_CLOCK')
  session=raw['date'].isoformat() if hasattr(raw['date'],'isoformat') else raw['date']
  if session<calendar[0]['period_id']:continue
  need(session in di,'ROW_OUTSIDE_CLIPPED_CALENDAR')
  ordinal=raw['source_row_id'];need(type(ordinal) is int and ordinal>=0 and session not in found and ordinal not in ordinals,'DUPLICATE_DATE_OR_ORDINAL')
  found[session]=raw;ordinals.add(ordinal)
 return found

def classify(core,raw,session,cut,field):
 q=dict(raw,date=session);need(type(q['field_issue_mask']) is int and q[field+'_purpose_quality_ready']==((q['field_issue_mask']&core.PRICE_MASKS[field])==0),'EXACT_FIELD_MASK')
 cell=core.quote_leaf(q,field,session,cut,cut)
 status=cell['state'] if cell['state']!='HELD' else cell['reason'];need(status in CODES and status!='NO_OBSERVATION','DECLARED_PHYSICAL_LEAF_STATE')
 return status,cell

def populate_row(raw_rows,calendar,core,*,complete_frame_proof):
 need(complete_frame_proof is True,'NO_ABSENCE_WITHOUT_COMPLETE_FRAMES')
 found=row_index(raw_rows,calendar);values=np.full((len(calendar),len(FIELDS)),np.nan,dtype='<f8');states=np.zeros(values.shape,dtype='u1');ordinals=np.full(len(calendar),-1,dtype='<i8');observed_counts=Counter();absence=[]
 for j,slot in enumerate(calendar):
  session=slot['period_id'];raw=found.get(session)
  if raw is None:
   absence.append(session);continue
  ordinals[j]=raw['source_row_id']
  for k,field in enumerate(FIELDS):
   status,cell=classify(core,raw,session,slot['input_ready_at'],field);states[j,k]=CODES[status];observed_counts[status]+=1
   if status=='VALID':values[j,k]=cell['value']
 return values,states,ordinals,dict(observed_rows=len(found),known_absence_slots=absence,observed_field_states=dict(observed_counts),total_slots=len(calendar),absence_only_after_full_frame_closure=True)

def verify_row(raw_rows,calendar,core,values,states,ordinals,*,complete_frame_proof):
 need(complete_frame_proof is True,'QA_ABSENCE_REQUIRES_FRAME_CLOSURE');found=row_index(raw_rows,calendar);checks=0
 need(values.shape==states.shape==(len(calendar),5) and ordinals.shape==(len(calendar),),'SUPPLEMENT_SHAPE')
 for j,slot in enumerate(calendar):
  raw=found.get(slot['period_id'])
  if raw is None:
   need(int(ordinals[j])==-1 and (states[j]==0).all() and np.isnan(values[j]).all(),'PROVED_ABSENCE_SLOT')
  else:
   need(int(ordinals[j])==raw['source_row_id'],'EXACT_ORIGINAL_ORDINAL')
   for k,field in enumerate(FIELDS):
    status,cell=classify(core,raw,slot['period_id'],slot['input_ready_at'],field);need(int(states[j,k])==CODES[status],'FIELD_STATUS_ROUNDTRIP')
    if status=='VALID':need(struct.pack('<d',float(values[j,k]))==struct.pack('<d',float(cell['value'])),'FIELD_FLOAT64_BITS')
    else:need(np.isnan(values[j,k]),'NONVALID_IS_NOT_ECONOMIC_ZERO')
  checks+=5
 return dict(field_checks=checks,original_ordinals_compared=True,quality_and_clock_via_frozen_quote_leaf=True,independent_factor_arithmetic=False)

def append_arrays(old_files,row,out):
 need(not out.exists(),'EXCLUSIVE_NEW_ARRAY_DIRECTORY');out.mkdir();refs=[];proof=[]
 for name,newrow in zip(('values','states','source_ordinals'),row,strict=True):
  oldpath=checked(old_files[name]);old=np.load(oldpath,mmap_mode='r',allow_pickle=False);need(old.shape[1:]==newrow.shape and old.dtype==newrow.dtype,'MATCHED_ROW_DTYPE_GEOMETRY')
  target=out/(name+'.npy');new=np.lib.format.open_memmap(target,mode='w+',dtype=old.dtype,shape=(old.shape[0]+1,*old.shape[1:]));h0=sha256();h1=sha256()
  for start in range(0,old.shape[0],64):
   stop=min(start+64,old.shape[0]);new[start:stop]=old[start:stop];before=old[start:stop].tobytes(order='C');after=new[start:stop].tobytes(order='C');need(before==after,'OLD_PREFIX_BYTE_IDENTITY');h0.update(before);h1.update(after)
  new[-1]=newrow;new.flush();need(target.stat().st_ino!=oldpath.stat().st_ino or target.stat().st_dev!=oldpath.stat().st_dev,'NEW_FILE_NOT_OLD_HARDLINK');need(target.stat().st_nlink==1,'NEW_ARRAY_INDEPENDENT_FILE')
  proof.append(dict(name=name,old_file=old_files[name],old_rows=old.shape[0],old_array_payload_sha256=h0.hexdigest(),new_prefix_payload_sha256=h1.hexdigest(),new_file_independent=True,new_native_appended_at_row=old.shape[0]));refs.append(pin(target));del new,old;checked(old_files[name])
 return refs,proof

def context():
 release=json.loads((HERE/'RELEASE.json').read_bytes())
 for ref in release['pins']:checked(ref)
 plan=json.loads(checked(release['plan']).read_bytes());need(plan['native']==NATIVE and plan['axis_column']==AXIS_COLUMN and len(plan['additional_parts'])==11,'EXACT_NATIVE_SCOPE')
 for ref in plan['control_pins']:checked(ref)
 return plan

def preflight():
 p=context();return dict(status='BUCKET37_SINGLE_ROW_SUPPLEMENT_PREPARATION_ONLY',native=NATIVE,source_frames=len(p['windows']),additional_container_reads=len(p['additional_parts']),encoded_bytes=sum(x['bytes'] for x in p['additional_parts']),old_rows=2757,new_rows=2758,reference_membership_changed=False,real_prepare_executed=False,effects=False)

def prepare_data():
 plan=context();request=json.loads(checked(plan['request']).read_bytes());oldcapsule=json.loads(checked(plan['old_capsule']).read_bytes());calendar=json.loads(checked(request['input']['calendar']).read_bytes())['calendar'];need(len(calendar)==503 and calendar[0]['period_id']=='2009-01-06' and calendar[-1]['period_id']=='2010-12-31','ORIGINAL503_CALENDAR')
 core=load_module(request['code']['supply'],'_supplement37_frozen_supply');frames=load_module(request['code']['carrier'],'_supplement37_original_frames');hasher=load_module(request['code']['frame'],'_supplement37_c89')
 index=json.loads(checked(plan['native_index']).read_bytes());clipped={str(NATIVE):index['observations'][str(NATIVE)]};need(NATIVE not in index['natives_without_observations'] and not index['native_coverage_unresolved'] and not index['blocking_input_issues'],'OBSERVED_COMPLETE_NATIVE_NOT_IMPUTED_ABSENCE')
 with ExitStack() as stack:
  reader=frames.Frames(dict(parts=plan['additional_parts'],prepared_encoded_cap=128*2**20),{'observations':clipped},stack,hasher,64*2**20)
  raw=reader.native(NATIVE,calendar[-1]['period_id']);additional_reads=list(reader.reads);need(reader.used=={(w['path'],w['cache_row_group']) for w in plan['windows']},'ALL11_AND_ONLY_DECLARED_FRAMES')
  values,states,ordinals,stateproof=populate_row(raw,calendar,core,complete_frame_proof=True);qa=verify_row(raw,calendar,core,values,states,ordinals,complete_frame_proof=True)
 files={Path(x['path']).stem:x for x in oldcapsule['files']};refs,prefix=append_arrays(files,(values,states,ordinals),HERE/'shared_market');native_columns=oldcapsule['native_columns']+[AXIS_COLUMN]
 need(AXIS_COLUMN not in oldcapsule['native_columns'] and len(native_columns)==2758 and len(set(native_columns))==2758,'APPEND_ONLY_ROW_AXIS')
 count=Counter(oldcapsule['quote_states']);count.update(stateproof['observed_field_states'])
 capsule=oldcapsule|dict(request=plan['request'],files=refs,shape=[2758,503,5],native_columns=native_columns,quote_states=dict(count),model=request['input'],supplement_read_stages=[dict(native=NATIVE,original_stage_ledger_containers=len(oldcapsule['read_ledger']),additional_cache_container_reads=additional_reads,additional_container_count=len(additional_reads),additional_encoded_bytes=sum(x['bytes'] for x in additional_reads),repeated_container_reads_disclosed=True,source_archive_reads=0)],supplement_scope_binding=pin(HERE/'PLAN.json'))
 with (HERE/'shared_market/INPUT_READY.json').open('x') as f:json.dump(capsule,f,ensure_ascii=False,indent=2)
 witness=dict(status='ONE_NATIVE_SOURCE_PROJECTION_AND_OLD_PREFIX_BYTE_QA_PASSED_NOT_FACTOR_PRODUCTION',native=NATIVE,stateproof=stateproof,new_row_QA=qa,old_prefix_byte_proofs=prefix,original_array_hashes_retained=True,new_array_files=refs,input_capsule=pin(HERE/'shared_market/INPUT_READY.json'),additional_reads=additional_reads,old_read_ledger=oldcapsule['read_ledger'],total_historical_container_read_events=len(oldcapsule['read_ledger'])+len(additional_reads),new_prepare_source_archive_reads=0,reference_and_calendar_unchanged=True,independent_factor_arithmetic=False,effects=False)
 with (HERE/'SUPPLEMENT_WITNESS.json').open('x') as f:json.dump(witness,f,ensure_ascii=False,indent=2)
 return witness
if __name__=='__main__':
 need(sys.argv[1:]==['preflight'],'CLI_PREPARATION_ONLY_NO_REAL_DATA_EXECUTION')
 print(json.dumps(preflight()))
