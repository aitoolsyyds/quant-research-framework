"""Bounded per-bucket preparation/independent expected/own-NULL/check. No full run CLI."""
from pathlib import Path
from collections import Counter
import importlib.util,json,gzip,argparse,math
import kernel,oracle
H=Path(__file__).resolve().parent;G=H.parent;B=G.parent
s=importlib.util.spec_from_file_location('_momrev_existing_fullmask',G/'fam_final_state_context_v2/context.py');F=importlib.util.module_from_spec(s);s.loader.exec_module(F)
pin,doc,checked,save,rows=F.pin,F.doc,F.checked,F.save,F.rows
SV=F.SV;PV='PROJECT_DECISION20210104_NASDAQ202012_COMPLETE_MOMREV_STRICT_INDEX_QCUT_v1';CV='REAL_MOMREV_STRICT_INDEX_OWN_ABSENCE_CANDIDATE_V1'
def release():
 d=doc(H/'RELEASE.json')
 for r in d['pins']:checked(r)
 return d

def prepare(bucket,folder,plan):
 import pyarrow.parquet as pq
 import pyarrow as pa
 pa.set_cpu_count(2);pa.set_io_thread_count(2)
 ready=doc(checked(plan['input_ready']));original=doc(checked(plan['own_expected']));factref=original['inputs'][0];lookup={}
 # Existing accepted A16 fullprefix/extension only; no archive or old factor result.
 for kind in ['prefix','monthly_extension']:
  ref=ready[kind];p=checked(ref)
  for r in pq.read_table(p,columns=['permaticker','month'],use_threads=False).to_pylist():
   key=r['permaticker'],r['month'];assert key not in lookup,'DUPLICATE_NATIVE_MONTH';lookup[key]=True
 bynative={}
 for n,m in lookup:bynative.setdefault(n,[]).append(m)
 masks,mp,axis,arrays=F.fullmasks()
 def bundles():
  count=0
  for i,fact in enumerate(rows(factref)):
   n,m=fact['native'],fact['month'];assert n%64==bucket and fact['prefix_complete']is True
   q=F.ownmask(n,m,fact['signal_available_at'],masks,axis,arrays)
   assert fact['own_qualification']['state']==1 and F.clock(fact['own_qualification']['known_at'])==F.clock(q['known_at'])==F.clock(fact['signal_available_at'])
   known=[v for v in bynative.get(n,[])if v<=m];assert len(known)==fact['observed_prefix_count'],'ACCEPTED_PREFIX_COUNT_NOT_RECONCILED'
   assert min([m]+known)>='1997-12'and kernel.lagmonth(m,37)>='1997-12'
   required={kernel.lagmonth(m,j)for j in kernel.LAGS};count+=1
   yield dict(native=n,month=m,signal_available_at=fact['signal_available_at'],latest_input_available_at=q['known_at'],own_qualification=q,
    complete_prefix_proven=True,prefix_count=len(known),present_required_months=sorted(required&set(known)),target_observed=m in known,
    source_fact=dict(artifact=factref,line=i),input_ready=plan['input_ready'],input_pins={k:ready[k]for k in ['prefix','monthly_extension']},snapshot_id=fact['input_bundle']['sha256'],clock_validation='INHERITED_ACCEPTED_PREFIX_COMPLETENESS_AND_OWN_QUALIFICATION_CLOCK',reference_unknown=masks[m]['unknown'])
  assert count==plan['keys']
 ref=F.V.write_rows(folder/'INPUTS.jsonl.gz',bundles());save(folder/'PREPARED.json',dict(inputs=ref,keys=plan['keys'],source_plan=plan,release=pin(H/'RELEASE.json'),fullmask_pins=mp,market_columns_read=['permaticker','month'],return_value_reads=0))

def canonical(b,answer):
 return dict(native=b['native'],month=b['month'],period=b['month'].replace('-',''),component='value',source_id='OSAP:2026.10:MomRev',source_version=SV,project_version=PV,context_version=CV,origin='REAL',snapshot_id=b['snapshot_id'],raw_kind='float64',value=None,**answer,signal_available_at=b['signal_available_at'],latest_input_available_at=b['latest_input_available_at'],actual_available_at=None,actual_published_at=None,own_qualification=b['own_qualification'],source_fact=b['source_fact'],source_inputs=b['input_pins'],input_ready=b['input_ready'],clock_validation=b['clock_validation'],whole_reference_pool_used=False,reference_pool_required_for_remaining_branch=answer['state_candidate']!='SOURCE_NULL',full_factor_state_certified=False,formal_credit=0,qcut_calls=0,momentum_calls=0,return_zero_fill_calls=0)
def main():
 p=argparse.ArgumentParser();p.add_argument('phase',choices=['prepare','expected','produce','check']);p.add_argument('bucket',type=int);a=p.parse_args();release();assert 0<=a.bucket<64
 plan=doc(H/'PLAN.json')['buckets'][a.bucket];assert plan['bucket']==a.bucket;folder=H/'runs'/f'bucket_{a.bucket:02d}'
 if a.phase=='prepare':folder.mkdir(parents=True,exist_ok=False);prepare(a.bucket,folder,plan);return
 prepared=doc(folder/'PREPARED.json');assert prepared['release']==pin(H/'RELEASE.json')and prepared['source_plan']==plan
 if a.phase in ['expected','produce']:
  if a.phase=='expected':assert not(folder/'PRODUCED.json').exists();fn=oracle.expected;name='EXPECTED'
  else:checked(doc(folder/'EXPECTED_READY.json')['expected']);fn=kernel.produce;name='CANDIDATES'
  ref=F.V.write_rows(folder/(name+'.jsonl.gz'),(canonical(b,fn(b))for b in rows(prepared['inputs'])))
  save(folder/('EXPECTED_READY.json'if a.phase=='expected'else'PRODUCED.json'),dict(expected=ref)if a.phase=='expected'else dict(output=ref,expected_ready=pin(folder/'EXPECTED_READY.json')));return
 ready=doc(folder/'EXPECTED_READY.json');made=doc(folder/'PRODUCED.json');assert made['expected_ready']==pin(folder/'EXPECTED_READY.json');counts=Counter();seen=set()
 for r,w in zip(rows(made['output']),rows(ready['expected']),strict=True):
  assert r==w;k=r['native'],r['month'];assert k not in seen;seen.add(k);counts[r['state_candidate']]+=1
 assert len(seen)==plan['keys'];save(folder/'CHECK.json',dict(keys=len(seen),counts=dict(counts),full_key_state_comparison=True,finite_arithmetic_cases=0,all_keys_independent_arithmetic=False,formal_credit=0,final_factor_certified=False))
if __name__=='__main__':main()
