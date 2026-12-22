"""Canonical FAM state adapter. Separate expectation truth table, bounded summaries."""
from pathlib import Path
from collections import Counter
from datetime import datetime
import importlib.util,json,gzip,argparse
import numpy as np
H=Path(__file__).resolve().parent;G=H.parent
s=importlib.util.spec_from_file_location('_fam_v1_readers',G/'fam_final_state_context_v1/context.py');V=importlib.util.module_from_spec(s);s.loader.exec_module(V)
pin,doc,checked,save,rows=V.pin,V.doc,V.checked,V.save,V.rows
SOURCE='OSAP:2026.10:FirmAgeMom';SV='9f053398c4995651d822e90d81526d0644c6f3e5';PV='PROJECT_NASDAQ_VENDOR_OBSERVED_MONTH_AGE_NOMINAL_FILTER_MOM5_v1';CV='REAL_FAM_FINAL_OWN_NULL_FULL_REFERENCE_STATE_CONTEXT_V2'
def clock(x):
 d=datetime.fromisoformat(x);assert d.tzinfo is not None and d.utcoffset()is not None;return d

def fullmasks():
 out,refs=V.masks();ready=doc(V.Q/'READY.json')
 with np.load(V.Q/'axis.npz',allow_pickle=False)as a:axis={int(n):i for i,n in enumerate(a['native'])}
 arrays={}
 for part in sorted({v['part']for v in out.values()}):
  with np.load(V.Q/part/'raster.npz',allow_pickle=False)as a:
   for m,v in out.items():
    if v['part']==part:arrays[m]=a['state'][v['index']].copy()
 return out,refs,axis,arrays

def ownmask(native,month,signal,masks,axis,arrays):
 assert native in axis and month in masks,'QUALIFICATION_IDENTITY'
 assert int(arrays[month][axis[native]])==1,'OWN_NOT_ELIGIBLE_IN_REAL_FULL_MASK'
 node=masks[month]['qualification_node'];assert clock(node['known_at_model'])<=clock(signal),'OWN_QUALIFICATION_AFTER_SIGNAL'
 return dict(state=1,known_at=node['known_at_model'],node=masks[month]['node'],axis_index=axis[native],raster=masks[month]['raster'],row_index=masks[month]['index'])

def independent_truth(own_reason,own_decision,lag_state,unknown):
 # Source truth table independently written: no call to producer decision.
 # Current prefilter exclusion or absent observed target removes the signal row.
 if own_decision=='EXCLUDE':
  assert own_reason in {'EXCLUDED_ABS_NOMINAL_LT5','EXCLUDED_AGE_LT12','NO_OBSERVED_TARGET_MONTH'}
  return 'SOURCE_NULL','OWN_SOURCE_FILTER_EXCLUDES_OR_CONFIRMED_ABSENCE'
 assert own_decision=='PASS'
 # Missing/filtered calendar lag gives NaN multiplicative product for EVERY bin.
 truth={'SOURCE_NULL':('SOURCE_NULL','REQUIRED_CALENDAR_LAG_ABSENT_OR_FILTERED'),
        'HELD_LAG_EVIDENCE':('HELD','REQUIRED_LAG_EVIDENCE_UNKNOWN')}
 if lag_state in truth:return truth[lag_state]
 assert lag_state=='PENDING_REFERENCE_AND_RETURN_POLICY'
 if unknown==0:raise RuntimeError('INDEPENDENT_EXPECTATION_REQUIRES_ORIGINAL_NUMERICAL_BRANCH')
 return 'HELD','INCOMPLETE_FULL_REFERENCE_QUALIFICATION'

def producer_decision(own,lag,unknown):
 if own['pre_filter_decision']=='EXCLUDE':return 'SOURCE_NULL','OWN_SOURCE_FILTER_EXCLUDES_OR_CONFIRMED_ABSENCE'
 assert own['pre_filter_decision']=='PASS'
 if lag=='SOURCE_NULL':return 'SOURCE_NULL','REQUIRED_CALENDAR_LAG_ABSENT_OR_FILTERED'
 if lag=='HELD_LAG_EVIDENCE':return 'HELD','REQUIRED_LAG_EVIDENCE_UNKNOWN'
 assert lag=='PENDING_REFERENCE_AND_RETURN_POLICY'
 if unknown>0:return 'HELD','INCOMPLETE_FULL_REFERENCE_QUALIFICATION'
 raise RuntimeError('COMPLETE_REFERENCE_REQUIRES_FROZEN_MATH_AND_EXPLICIT_RETURN_POLICY')

def summary_lags(pairs,expected):
 out={}
 for production,wanted in pairs:
  source=doc(checked(wanted))['cases']if expected else rows(production)
  for i,r in enumerate(source):
   k=r['native'],r['month'];assert k not in out
   state=r['state_candidate'];latest=None
   if not expected:
    assert r['source_id']==SOURCE and r['source_version']==SV and r['project_version']==PV
    assert r['actual_available_at']is r['actual_published_at']is None and r['return_zero_fill_calls']==0
    ds=r['all_five_lag_diagnostics']
    if state=='SOURCE_NULL':
     witness=r['null_witness'];assert witness['terminal_null_witness']is True
     ds=[witness] # Only sufficient witness clocks; irrelevant lag/pool excluded.
    times=[d['latest_required_at']for d in ds if d['latest_required_at']is not None]
    latest=max(times,key=clock)if times else None
    assert all(clock(t)<=clock(r['signal_available_at'])for t in times)
   # Compact only; never retain329k dictionaries of five lag diagnostics.
   out[k]=(state,latest,wanted,production,i)
 assert len(out)==328361
 return out

def canonical(fact,ownref,ownexp,ownprod,index,state,reason,qualification,lag,mask):
 n,m=fact['native'],fact['month'];signal=fact['signal_available_at']
 assert fact['origin']=='REAL'and fact['source_version']==SV
 assert fact['actual_published_at']is fact['actual_available_at']is None
 q=fact['own_qualification'];assert q['state']==1 and clock(q['known_at'])==clock(qualification['known_at'])
 # Existing own qualification is known exactly at decision. Thus it dominates
 # all admitted own/required-lag clocks; this is inherited, NOT re-audited raw QA.
 assert clock(q['known_at'])==clock(signal),'QUALIFICATION_CLOCK_NOT_DECISION_REQUIRES_NEW_CLOCK_PROOF'
 assert clock(fact['latest_input_available_at'])<=clock(signal)
 if lag and lag[1]is not None:assert clock(lag[1])<=clock(signal)
 required=dict(own_qualification=qualification,own_raw_fact=dict(artifact=ownref,line=index,key=[n,m]),own_independent_expected=dict(artifact=ownexp,line=index),own_candidate=dict(artifact=ownprod,line=index))
 if lag:
  required['calendar_lag']=dict(independent_expected=dict(artifact=lag[2],line=lag[4]),candidate=dict(artifact=lag[3],line=lag[4]),state=lag[0],clock_validation='INHERITED_ROOT_ACCEPTED_TYPED_CLOCK_SOURCE_QA')
 if reason=='INCOMPLETE_FULL_REFERENCE_QUALIFICATION':
  required['rank_pool']=dict(node=mask['node'],unknown=mask['unknown'],raster=mask['raster'],row_index=mask['index'],known_at_model=mask['qualification_node']['known_at_model'])
 return dict(native=n,month=m,period=m.replace('-',''),component='value',source_id=SOURCE,source_version=SV,project_version=PV,context_version=CV,
  snapshot_id=fact['input_bundle']['sha256'],origin='REAL',raw_kind='float64',unit='SIMPLE_PRICE_INDEX_MOMENTUM',state=state,value=None,reason=reason,
  signal_available_at=signal,latest_input_available_at=q['known_at'],latest_required_at=q['known_at'],actual_published_at=None,actual_available_at=None,
  own_qualification=qualification,source_evidence=required,clock_verification='INHERITED_ACCEPTED_OWN_FACT_AND_LAG_CLOCKS_PLUS_REAL_FULL_MASK_OWN_LOOKUP',
  whole_reference_pool_is_required=reason=='INCOMPLETE_FULL_REFERENCE_QUALIFICATION',formal_credit=0,qcut_calls=0,momentum_calls=0,return_zero_fill_calls=0,efficacy_authorized=False)

def generate(expected,ownpairs,lagpairs,masks,axis,arrays):
 lags=summary_lags(lagpairs,expected);seen=set();counts=Counter()
 for ownprod,ownexp in ownpairs:
  exp=doc(checked(ownexp));factsref=exp['inputs'][0];facts=rows(factsref)
  decisions=exp['cases']if expected else rows(ownprod)
  for i,(fact,r)in enumerate(zip(facts,decisions,strict=True)):
   k=fact['native'],fact['month'];assert k==(r['native'],r['month'])and k not in seen;seen.add(k)
   qualification=ownmask(*k,fact['signal_available_at'],masks,axis,arrays)
   l=lags.get(k)
   if expected:state,reason=independent_truth(r['reason'],r['decision'],l[0]if l else None,masks[k[1]]['unknown'])
   else:
    assert r['source_id']==SOURCE and r['source_version']==SV and r['project_version']==PV and r['signal_available_at']==fact['signal_available_at']
    assert clock(r['latest_required_at'])<=clock(fact['signal_available_at'])
    state,reason=producer_decision(r,l[0]if l else None,masks[k[1]]['unknown'])
   counts[state]+=1
   yield canonical(fact,factsref,ownexp,ownprod,i,state,reason,qualification,l,masks[k[1]])
 assert len(seen)==489677 and counts==Counter(SOURCE_NULL=191294,HELD=298383)

def main():
 p=argparse.ArgumentParser();p.add_argument('phase',choices=['preflight','expected','produce','check']);a=p.parse_args()
 release=doc(H/'RELEASE.json')
 for r in release['code_pins']:checked(r)
 masks,mp,axis,arrays=fullmasks();own,lag,sp=V.sources()
 if a.phase=='preflight':
  save(H/'PREFLIGHT.json',dict(months=192,unknown_min=min(x['unknown']for x in masks.values()),complete_months=[m for m,x in masks.items()if x['unknown']==0],source_pins=sp,mask_pins=mp,formal_credit=0));return
 if a.phase=='expected':
  assert not(H/'PRODUCED.json').exists()
  ref=V.write_rows(H/'EXPECTED.jsonl.gz',generate(True,own,lag,masks,axis,arrays))
  save(H/'EXPECTED_READY.json',dict(expected=ref,release=pin(H/'RELEASE.json'),source_pins=sp,mask_pins=mp,expected_answers_from='FROZEN_RAW_FACT_INDEPENDENT_OWN_AND_LAG_EXPECTATIONS',candidate_access='CANDIDATE_BYTES_HASHED_NOT_DECODED_AS_EXPECTED_ANSWERS',clock_verification='INHERITED_ACCEPTED_RAW_FACT_CLOCKS_AND_FULL_MASK_NODE',formal_credit=0));return
 ready=doc(H/'EXPECTED_READY.json');assert ready['release']==pin(H/'RELEASE.json')and ready['source_pins']==sp and ready['mask_pins']==mp
 if a.phase=='produce':
  ref=V.write_rows(H/'FAM_STATES.jsonl.gz',generate(False,own,lag,masks,axis,arrays));save(H/'PRODUCED.json',dict(output=ref,expected_ready=pin(H/'EXPECTED_READY.json'),formal_credit=0));return
 made=doc(H/'PRODUCED.json');assert made['expected_ready']==pin(H/'EXPECTED_READY.json');counts=Counter();seen=set()
 for r,w in zip(rows(made['output']),rows(ready['expected']),strict=True):
  assert r==w;k=r['native'],r['month'];assert k not in seen;seen.add(k);counts[r['state']]+=1
 assert len(seen)==489677 and counts==Counter(SOURCE_NULL=191294,HELD=298383)
 save(H/'CHECK.json',dict(status='CANONICAL_FULL_KEY_STATE_CLOCK_METADATA_EXPECTATION_MATCH',keys=len(seen),counts=dict(counts),output=made['output'],expected=ready['expected'],finite_arithmetic_cases=0,all_keys_independent_arithmetic=False,clock_validation='INHERITED_ACCEPTED_FACTS_AND_LAG_QA_NOT_FULL_RAW_CLOCK_RECOMPUTATION',original_source_sample_plan=pin(V.E/'SOURCE_SAMPLE_PLAN.json'),original_source_qa=pin(G/'fam_calendar_lag_full_collection_native_v2/ROOT_ACCEPTANCE.json'),formal_credit=0))
if __name__=='__main__':main()
