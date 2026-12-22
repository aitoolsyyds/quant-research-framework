"""FAM source-defined NULL short circuit; no return/qcut/math execution.
Preparation is read-only on all original evidence. Production/check are explicit CLI.
A complete reference month is NOT handled by this state-only adapter.
"""
from pathlib import Path
from collections import Counter
import json,gzip,hashlib,argparse
from datetime import datetime
import numpy as np
H=Path(__file__).resolve().parent;G=H.parent;B=G.parent
Q=B/'本地自动流水线_2026-12-03/history2_rolling_batches_v1/qualification_owned'
E=G/'fam_calendar_lag_full_execution_v1'
def pin(p):
 p=Path(p).resolve();h=hashlib.sha256()
 with p.open('rb')as f:
  for b in iter(lambda:f.read(1048576),b''):h.update(b)
 return dict(path=str(p),bytes=p.stat().st_size,sha256=h.hexdigest())
def doc(p):return json.loads(Path(p).read_text())
def checked(r):
 assert pin(r['path'])==r,('PIN_DRIFT',r['path']);return Path(r['path'])
def save(p,d):
 with Path(p).open('x')as f:json.dump(d,f,ensure_ascii=False,allow_nan=False,indent=2)
 return pin(p)
def rows(ref):
 with gzip.open(checked(ref),'rt')as f:
  for s in f:yield json.loads(s)
def decision(own,lag,unknown):
 if own=='EXCLUDE':return 'SOURCE_NULL','OWN_SOURCE_FILTER_EXCLUDES_OR_CONFIRMED_ABSENCE'
 assert own=='PASS'
 if lag=='SOURCE_NULL':return 'SOURCE_NULL','REQUIRED_CALENDAR_LAG_ABSENT_OR_FILTERED'
 if lag=='HELD_LAG_EVIDENCE':return 'HELD','REQUIRED_LAG_EVIDENCE_UNKNOWN'
 assert lag=='PENDING_REFERENCE_AND_RETURN_POLICY'
 if unknown>0:return 'HELD','INCOMPLETE_FULL_REFERENCE_QUALIFICATION'
 # Deliberately not a HELD/NULL substitute for frozen numerical execution.
 raise RuntimeError('COMPLETE_REFERENCE_REQUIRES_FROZEN_MATH_AND_EXPLICIT_RETURN_POLICY')
def masks():
 ready=doc(Q/'READY.json');refs=[pin(Q/'READY.json')];axis=pin(Q/'axis.npz');assert axis['sha256']==ready['axis']['sha256'];refs.append(axis)
 with np.load(checked(axis),allow_pickle=False)as a:
  native=a['native'].copy();assert len(native)==len(set(native))==21052
 grouped={};out={}
 for k,v in ready['nodes'].items():
  if k.startswith('DELAYED:'):grouped.setdefault(v['part'],[]).append((k,v))
 for part,items in sorted(grouped.items()):
  cp=Q/part/'COMMIT.json';c=doc(cp);refs.append(pin(cp));rp=Q/part/'raster.npz';ref=pin(rp);assert ref['sha256']==c['raster']['sha256'];refs.append(ref)
  with np.load(rp,allow_pickle=False)as a:
   for k,v in items:
    i=v['index'];assert str(a['keys'][i])==k;state=a['state'][i];assert state.shape==(21052,)and set(np.unique(state))<=set([0,1,2])
    counts=Counter(int(x)for x in state);assert dict(ELIGIBLE=counts[1],EXCLUDED=counts[0],UNKNOWN=counts[2])==v['census'];assert v['node']['is_XNAS_roster']is True and v['node']['domain']=='XNAS_COMMON_NATIVE_V2_1'
    raw=k.split(':',1)[1];m=raw[:4]+'-'+raw[4:]if '-'not in raw else raw
    assert m not in out;out[m]=dict(node=k,unknown=counts[2],state_counts=dict(counts),part=part,index=i,raster=ref,qualification_node=v['node'])
 assert len(out)==192 and sorted(out)[0]=='2010-01'and sorted(out)[-1]=='2025-12'
 return out,refs

def sources():
 ownroot=G/'fam_pre_rank_full_collection_v1/FINAL_ROOT_ACCEPTANCE.json';lagroot=G/'fam_calendar_lag_full_collection_native_v2/ROOT_ACCEPTANCE.json'
 own=doc(ownroot);lag=doc(lagroot);assert own['keys']==489677 and own['counts']==dict(EXCLUDE=161316,PASS=328361)
 assert lag['targets']==328361 and lag['SOURCE_NULL_candidates']==29978 and lag['pending_reference_and_return_policy']==298383
 checked(lag['collection']);checked(lag['native_exit']);assert doc(checked(lag['native_exit']))['native_exit']==0
 plan=doc(E/'PLAN.json');refs=[pin(ownroot),pin(lagroot),lag['collection'],lag['native_exit'],pin(E/'PLAN.json'),pin(E/'SOURCE_SAMPLE_PLAN.json')]
 ownpairs=[]
 for r in own['records']:
  for name in ['result','native_exit','candidates','expected']:checked(r[name]);refs.append(r[name])
  assert doc(checked(r['native_exit']))['native_exit']==0
  ownpairs.append((r['candidates'],r['expected']))
 lagpairs=[]
 for b in plan['batches']:
  f=E/'runs'/b['task'];prep=doc(f/'PREPARED.json');made=doc(f/'COMPUTED.json');check=doc(f/'CHECK.json')
  assert made['output']==check['output']and prep['expected']==made['expected']==check['expected']
  for phase in ['prepare','compute','check']:
   exit=E/'native'/b['task']/(phase+'.exit.json');r=doc(exit);assert r['source']=='OWN_SUBPROCESS_WAIT'and r['native_exit']==0;refs.append(pin(exit))
  for p in [f/'PREPARED.json',f/'COMPUTED.json',f/'CHECK.json']:refs.append(pin(p))
  for r in [prep['expected'],made['output']]:checked(r);refs.append(r)
  lagpairs.append((made['output'],prep['expected']))
 reuse=plan['exclusion_evidence'];lagpairs.append((reuse['candidate'],reuse['expected']))
 for r in reuse.values():
  if isinstance(r,dict)and'path'in r:checked(r);refs.append(r)
 return ownpairs,lagpairs,refs

def merged(use_expected,ownpairs,lagpairs,fullmask):
 lags={}
 for production,expected in lagpairs:
  source=doc(checked(expected))['cases']if use_expected else rows(production)
  for r in source:
   k=r['native'],r['month'];assert k not in lags;lags[k]=r['state_candidate']
 assert len(lags)==328361
 seen=set();count=Counter()
 for production,expected in ownpairs:
  source=doc(checked(expected))['cases']if use_expected else rows(production)
  for r in source:
   n,m=r['native'],r['month'];k=n,m;assert k not in seen;seen.add(k)
   own=r['decision']if use_expected else r['pre_filter_decision']
   if not use_expected:
    assert datetime.fromisoformat(fullmask[m]['qualification_node']['known_at_model'])<=datetime.fromisoformat(r['signal_available_at']),'QUALIFICATION_AFTER_SIGNAL'
   assert (k in lags)==(own=='PASS')
   state,reason=decision(own,lags.get(k),fullmask[m]['unknown']);count[state]+=1
   yield dict(native=n,month=m,source_id='OSAP:2026.10:FirmAgeMom',component='value',state=state,value=None,reason=reason)
 assert len(seen)==489677 and count==Counter(SOURCE_NULL=191294,HELD=298383)

def main():
 p=argparse.ArgumentParser();p.add_argument('phase',choices=['preflight','expected','produce','check']);a=p.parse_args()
 release=doc(H/'RELEASE.json')
 for r in release['code_pins']:checked(r)
 fullmask,maskpins=masks();own,lag,sourcepins=sources()
 if a.phase=='preflight':
  # No full489677 output or expected generated. Reads192 actual full masks.
  save(H/'PREFLIGHT.json',dict(status='SOURCE_EVIDENCE_AND_FULL_MASKS_READ_NOT_PRODUCED',months=fullmask,source_pins=sourcepins,mask_pins=maskpins,complete_reference_months=[m for m,v in fullmask.items()if not v['unknown']],formal_credit=0))
 elif a.phase=='expected':
  assert not(H/'PRODUCED.json').exists(),'EXPECTED_MUST_PRECEDE_PRODUCTION'
  ref=write_rows(H/'EXPECTED.jsonl.gz',merged(True,own,lag,fullmask))
  save(H/'EXPECTED_READY.json',dict(expected=ref,code_release=pin(H/'RELEASE.json'),source_pins=sourcepins,mask_pins=maskpins,from_frozen_independent_expectations=True,production_values_opened=False))
 elif a.phase=='produce':
  ready=doc(H/'EXPECTED_READY.json');assert ready['code_release']==pin(H/'RELEASE.json')and ready['source_pins']==sourcepins and ready['mask_pins']==maskpins
  ref=write_rows(H/'FAM_STATES.jsonl.gz',merged(False,own,lag,fullmask))
  save(H/'PRODUCED.json',dict(output=ref,expected_ready=pin(H/'EXPECTED_READY.json'),keys=489677,finite=0,formal_credit=0,return_zero_fill_calls=0,qcut_calls=0,momentum_calls=0))
 else:
  ready=doc(H/'EXPECTED_READY.json');made=doc(H/'PRODUCED.json');assert ready['code_release']==pin(H/'RELEASE.json')and ready['source_pins']==sourcepins and ready['mask_pins']==maskpins and made['expected_ready']==pin(H/'EXPECTED_READY.json')
  count=Counter();seen=set()
  for r,w in zip(rows(made['output']),rows(ready['expected']),strict=True):
   assert r==w and r['value']is None;k=r['native'],r['month'];assert k not in seen;seen.add(k);count[r['state']]+=1
  assert len(seen)==489677 and count==Counter(SOURCE_NULL=191294,HELD=298383)
  save(H/'CHECK.json',dict(status='FULL_EXACT_KEY_STATE_COMPARISON_FROZEN_EXPECTED',keys=len(seen),counts=dict(count),output=made['output'],expected=ready['expected'],full_structure=True,finite_factor_arithmetic_cases=0,all_keys_independent_arithmetic=False,original_lag_source_sample_plan=pin(E/'SOURCE_SAMPLE_PLAN.json'),source_sample_qa_root=pin(G/'fam_calendar_lag_full_collection_native_v2/ROOT_ACCEPTANCE.json'),formal_credit=0,efficacy_authorized=False))
def write_rows(path,items):
 assert not path.exists()
 with gzip.open(path,'xt')as f:
  for r in items:f.write(json.dumps(r,allow_nan=False)+'\n')
 return pin(path)
if __name__=='__main__':main()
