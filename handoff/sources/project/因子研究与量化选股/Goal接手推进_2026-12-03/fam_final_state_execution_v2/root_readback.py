from pathlib import Path
from collections import Counter
from datetime import datetime
import json,gzip,hashlib,numpy as np
H=Path(__file__).resolve().parent;G=H.parent;S=G/'fam_final_state_context_v2';Q=G.parent/'本地自动流水线_2026-12-03/history2_rolling_batches_v1/qualification_owned'
def pin(p):
 p=Path(p);h=hashlib.sha256();n=0
 with p.open('rb')as f:
  for x in iter(lambda:f.read(2<<20),b''):h.update(x);n+=len(x)
 return dict(path=str(p),bytes=n,sha256=h.hexdigest())
def checked(ref):assert pin(ref['path'])==ref;return Path(ref['path'])
def doc(p):return json.loads(Path(p).read_text())
def clock(v):
 d=datetime.fromisoformat(v);assert d.tzinfo is not None;return d
phases={};launches={}
for phase in ['expected','produce','check']:
 ep=H/'native/fam.final.state.full489677'/(phase+'.exit.json');lp=ep.with_name(phase+'.launch.json');e=doc(ep);l=doc(lp)
 assert e['native_exit']==0 and e['source']=='OWN_SUBPROCESS_WAIT' and e['reason'] is None and e['pid']==l['pid'] and e['identity']==l['identity'] and e['peak_sampled_rss']<=1<<30
 assert l['argv'][-2:]==[phase,'fam.final.state.full489677'] and Path(l['argv'][-3])==H/'recover.py'
 phases[phase]=pin(ep);launches[phase]=pin(lp)
ready=doc(S/'EXPECTED_READY.json');made=doc(S/'PRODUCED.json');check=doc(S/'CHECK.json')
assert ready['release']==pin(S/'RELEASE.json') and made['expected_ready']==pin(S/'EXPECTED_READY.json') and check['output']==made['output'] and check['expected']==ready['expected']
checked(check['output']);checked(check['expected']);checked(check['original_source_sample_plan']);checked(check['original_source_qa'])
maskready=doc(Q/'READY.json')
with np.load(Q/'axis.npz',allow_pickle=False)as z:axis=z['native'].copy()
rasters={};counts=Counter();reasons=Counter();months=Counter();buckets=Counter();seen=set();ref_unknown={}
with gzip.open(check['output']['path'],'rt')as actual,gzip.open(check['expected']['path'],'rt')as expected:
 for row,want in zip(actual,expected,strict=True):
  r=json.loads(row);w=json.loads(want);assert r==w
  n,m=r['native'],r['month'];key=n,m;assert key not in seen;seen.add(key)
  assert r['source_id']=='OSAP:2026.10:FirmAgeMom' and r['source_version']=='9f053398c4995651d822e90d81526d0644c6f3e5' and r['project_version']=='PROJECT_NASDAQ_VENDOR_OBSERVED_MONTH_AGE_NOMINAL_FILTER_MOM5_v1' and r['context_version']=='REAL_FAM_FINAL_OWN_NULL_FULL_REFERENCE_STATE_CONTEXT_V2'
  assert r['period']==m.replace('-','') and r['component']=='value' and r['value']is None and r['origin']=='REAL' and len(r['snapshot_id'])==64
  assert r['actual_available_at']is r['actual_published_at']is None and r['qcut_calls']==r['momentum_calls']==r['return_zero_fill_calls']==r['formal_credit']==0 and r['efficacy_authorized']is False
  assert clock(r['latest_input_available_at'])<=clock(r['signal_available_at']) and r['latest_required_at']==r['latest_input_available_at']
  own=r['own_qualification'];node=maskready['nodes'][own['node']];assert own['state']==1 and axis[own['axis_index']]==n and own['row_index']==node['index'] and own['known_at']==node['node']['known_at_model'] and clock(own['known_at'])==clock(r['signal_available_at'])
  path=own['raster']['path']
  if path not in rasters:
   checked(own['raster'])
   with np.load(path,allow_pickle=False)as z:rasters[path]=(z['state'].copy(),z['keys'].copy())
  state,keys=rasters[path];assert str(keys[own['row_index']])==own['node'] and int(state[own['row_index'],own['axis_index']])==1
  unknown=int((state[own['row_index']]==2).sum());assert unknown>0;ref_unknown[m]=unknown
  evidence=r['source_evidence'];assert evidence['own_raw_fact']['key']==[n,m] and evidence['own_qualification']==own
  if r['state']=='SOURCE_NULL':assert r['whole_reference_pool_is_required']is False and 'rank_pool'not in evidence
  else:
   assert r['state']=='HELD' and r['whole_reference_pool_is_required']is True and evidence['rank_pool']['unknown']==unknown
  counts[r['state']]+=1;reasons[r['reason']]+=1;months[m]+=1;buckets[n%64]+=1
assert len(seen)==489677 and counts==Counter(SOURCE_NULL=191294,HELD=298383) and dict(counts)==check['counts'] and len(months)==192 and len(buckets)==64 and min(ref_unknown.values())==206 and max(ref_unknown.values())==723
result=dict(status='ROOT_FAM_CANONICAL_FULL_HISTORY_STATE_CONTEXT_V2_ADOPTED_NOT_USABLE_FACTOR',keys=489677,months=192,buckets=64,counts=dict(counts),reasons=dict(reasons),full_key_state_and_canonical_metadata_comparisons=489677,own_qualification_rows_checked=489677,check=pin(S/'CHECK.json'),produced=pin(S/'PRODUCED.json'),expected_ready=pin(S/'EXPECTED_READY.json'),code_release=pin(S/'RELEASE.json'),execution_release=pin(H/'RELEASE.json'),native_exits=phases,native_launches=launches,output=check['output'],expected=check['expected'],accepted_usable_factor_definitions=0,finite_arithmetic_cases=0,all_keys_independent_arithmetic=False,inherited_source_sample_targets=726,inherited_source_sample_lag_coordinates=3630,inherited_source_sample_qa=check['original_source_qa'],full_reference_pool_confirmed=False,reference_unknown_months=192,reference_unknown_min=206,reference_unknown_max=723,return_policy_adopted=False,strict_historical_PIT=False,old_D53_allHELD_preserved=True,efficacy_authorized=False,formal_posted=False)
with(H/'ROOT_ACCEPTANCE.json').open('x')as f:json.dump(result,f,ensure_ascii=False,indent=2)
print(json.dumps({k:result[k]for k in ['status','keys','counts','months','buckets','accepted_usable_factor_definitions','finite_arithmetic_cases']},ensure_ascii=False))
