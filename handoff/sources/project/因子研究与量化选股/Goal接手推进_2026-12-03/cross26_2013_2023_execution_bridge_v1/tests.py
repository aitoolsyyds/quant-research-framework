"""Exact metadata/original entry contracts only. No Market or formula is invoked."""
from pathlib import Path
import ast,copy,json,io
import numpy as np
import binding as B
import run as R

def main():
 B.verify();manifest=B.doc(B.pin(B.H/'PLAN.json'));scope_records=[];alljobs=[]
 for y in B.YEARS:
  a=B.adoption(y);q=B.doc(B.queue_ref(y));gold=B.doc(q['gold']);req=B.doc(q['request']);sample_keys={tuple(x['key'])for x in gold['values']};seen=[];sample_union=[];keys=0
  blocks,total=B.C.inventory(req,q['full_offsets']);need=B.need
  with np.load(B.checked(req['input']['output_mask']),allow_pickle=False)as m:
   counts={str(d):26*sum(int(n)%64==0 and state==1 for n,state in zip(m['native'],states,strict=True))for d,states in zip(m['observations'].tolist(),m['state'],strict=True)}
  need(q['keys']==a['keys']and q['sample_count']==a['sample_count']==312 and q['full_output_endpoints']==total and q['full_offsets']==list(range(0,total,8)),'EXACT_YEAR_GRID')
  for j in q['jobs']:
   p=B.doc(j['plan']);wrapper=Path(p['execution_invocation']['plan_ref_file']);need(json.loads(wrapper.read_text())==j['plan'],'EXACT_ACTUAL_PLAN_WRAPPER');argv=B.C.segment_invocation(p,j['plan']);need(argv==p['execution_invocation']['expected_segment_argv'],'ORIGINAL_ACTUAL_SEGMENT_ARGV')
   days=[d for offset in j['offsets']for d in blocks[offset]];cases={k for k in sample_keys if k[0]in days};need(p['scope']==req['scope']and p['request']==a['request']and p['gold']==a['gold']and p['shared_manifest']==a['capsule']and p['selected_endpoint_dates']==days and set(map(tuple,p['prespecified_sample_keys']))==cases and p['expected_keys']==j['expected_keys']==sum(counts[d]for d in days)and j['sample_count']==len(cases),'EXACT_SOURCE_TARGET_GOLD_PROJECTION')
   need(p['rss_bytes']==1<<30 and p['threads']==2 and p['output_bytes']==256<<20 and not Path(p['execution_invocation']['target']).exists()and not(Path(j['directory'])/'COMPLETED.json').exists(),'FRESH_METADATA_NO_PRIOR_FACTOR')
   seen+=j['offsets'];sample_union+=list(cases);keys+=j['expected_keys'];alljobs.append(j)
  need(seen==q['full_offsets']and len(seen)==len(set(seen))and keys==q['keys']and set(sample_union)==sample_keys and len(sample_union)==len(sample_keys),'EXACT_COMPLETE_DISJOINT_UNION')
  runner,sup=B.runner(y);need(runner.__code__ is B.C.run_segments.__code__ and runner.__globals__['H']==B.H/'years'/y and runner.__globals__['original'].job is B.job and sup.HERE==B.H/'years'/y,'ORIGINAL_CODE_OBJECTS_PRIVATE_NATIVE_OWNER')
  scope_records.append(dict(year=y,scope=q['scope'],segments=len(q['jobs']),keys=keys,samples=len(sample_union),endpoints=total,input_provenance=a['input_provenance_kind'],original_prepare_exit=a['original_prepare_exit']))
 B.need(len(alljobs)==176 and sum(x['keys']for x in scope_records)==2922894 and sum(x['samples']for x in scope_records)==3432,'EXACT176_SCOPE_TOTALS')
 # Real original execution.context entry, without calling segment/compute, for first/last plans.
 execution=B.load(B.V/'execution.py','_original_v6_context_only')
 for y in ['2013','2023']:
  q=B.doc(B.queue_ref(y))
  for j in [q['jobs'][0],q['jobs'][-1]]:execution.context(B.doc(j['plan']))
 B.need(scope_records[-1]['original_prepare_exit']is None and scope_records[-1]['input_provenance']=='ROOT_ORPHAN_ARRAY_CHECK0_PREPARE_EXIT_UNKNOWN','NO_2023_PREPARE0_FABRICATION')
 # Exact original run source with only pointer substitutions and one owner receipt hook.
 raw=(B.FROZEN/'run.py').read_text().replace('import bridge as B','import binding as B').replace("B.pin(H/'plans'/y/'QUEUE.json')",'B.queue_ref(y)').replace("B.pin(H/'sources'/y/'INPUT_SOURCE_BINDING.json')",'B.source_binding(y)').replace("B.need(not(H/'FAILED.json').exists(),'FAILED_QUEUE_NO_AUTORETRY');records=[]","B.need(not(H/'FAILED.json').exists(),'FAILED_QUEUE_NO_AUTORETRY');B.started(mode,years);records=[]")
 B.need(raw==(B.H/'run.py').read_text(),'ONLY_METADATA_ADDRESS_AND_OWNER_RECEIPT_DIFF')
 result=dict(status='PASS176_METADATA_FULL_UNION_ORIGINAL_ENTRY_NO_FACTOR',scopes=scope_records,segments=176,keys=2922894,samples=3432,actual_original_context_calls=4,original_runner_code_objects_exact=True,original_fullchecker_not_modified=True,prepare_calls=0,oracle_calls=0,real_factor_calls=0,formal_credit=0)
 B.save(B.H/'TEST_RESULT.json',result);print(json.dumps(result,ensure_ascii=False))
if __name__=='__main__':main()
