"""Freeze original V6 full-collect plan from completed segment proofs; no execution."""
from pathlib import Path
import json,sys
H=Path(__file__).absolute().parent;G=H.parent;V=G/'cross26_block_continuation_candidate_v6';Q=G/'cross26_2011_remaining_segments_v1'
sys.path.insert(0,str(V))
from adapter import pin,checked
from pair_validation import doc,need
from receipts import collect_receipt

def save(p,r):
 with p.open('x')as f:json.dump(r,f,ensure_ascii=False,indent=2)
 return pin(p)

def prepare_current0(target):
 target=Path(target);need(target.is_absolute() and not target.exists(),'EXCLUSIVE_NEW_COLLECT_PLAN_OWNER')
 for ref in doc(pin(Q/'RELEASE.json'))['pins']:checked(ref)
 q=doc(pin(Q/'QUEUE.json'));adoption=doc(q['prefix_adoption']);need(adoption['status']=='ROOT_FAILED_PREFIX16_BLOCKS_INHERITABLE_PARTIAL_STATE_CHECK_ADOPTED_NOT_FULL_SCOPE','EXACT_ADOPTED_PREFIX')
 groups=[adoption['validation']]
 for job in q['jobs']:
  done=doc(pin(Path(job['directory'])/'COMPLETED.json'));need(done['status']=='SEGMENT_NATIVE_AND_ORIGINAL_PARTIAL_CHECK_PASSED_NOT_FULL_SCOPE','WAIT_ALL_EIGHT_SEGMENTS')
  groups.append(done['validated_group'])
 seen=[];keys=0;samples=0
 for item in groups:
  proof=doc(item['proof']);collect_receipt(item,proof,doc(item['check_exit']),doc(item['check_launch']));need(proof['request']==q['request'] and proof['gold']==q['gold'],'ONE_SCOPE_FULL_REQUEST_GOLD');seen.extend(proof['offsets']);keys+=proof['keys'];samples+=doc(proof['partial_check'])['independent_samples']
 need(sorted(seen)==list(range(0,252,8)) and len(seen)==len(set(seen)) and keys==293202,'COMPLETE_DISJOINT_32_OFFSETS')
 gold=doc(q['gold']);need(samples==len(gold['values'])==gold['sample_count'],'FULL_FIXED_SAMPLE_COVERAGE')
 first=doc(q['jobs'][0]['plan']);sources=first['source_pins']+[pin(Q/'RELEASE.json'),pin(Q/'QUEUE.json'),q['prefix_adoption']]
 plan={k:first[k] for k in ['scope','request','gold','shared_manifest','original_input_closure','producer','checker','rss_bytes','threads','output_bytes']};plan.update(source_pins=sources,validated_groups=groups,expected_keys=keys,expected_sample_count=samples,full_offsets=sorted(seen),single_native_compute_success_claimed=False)
 target.mkdir();pref=save(target/'COLLECT_PLAN.json',plan);wrapper=target/'COLLECT_PLAN_REF.json';save(wrapper,pref)
 argv=[str(G.parents[1]/'.venv-qlib/bin/python'),'-B','-u',str(V/'execution.py'),'collect',str(wrapper),str(target/'full_collection')]
 save(target/'COLLECT_DISPATCH_PLAN.json',dict(collect_plan=pref,argv=argv,phase='check',rss_bytes=1<<30,threads=2,wall_seconds=7200,actual_started=False,formal_credit=0));return pref
