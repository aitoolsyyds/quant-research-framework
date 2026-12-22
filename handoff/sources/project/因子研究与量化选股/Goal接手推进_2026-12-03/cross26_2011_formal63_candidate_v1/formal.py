"""63-scope provenance checks over existing original cross26 axis/atomic transaction."""
from pathlib import Path
from types import FunctionType
from collections import Counter
import importlib.util,json,sys
H=Path(__file__).absolute().parent;G=H.parent;V=G/'cross26_block_continuation_candidate_v6';PREP=G/'cross26_2011_segmented_controller_candidate_v1'
sys.path.insert(0,str(V))
from adapter import pin,checked
from pair_validation import doc,need,inventory
from receipts import collect_receipt
from execution import full_scope_output_budget

def load(path,name):
 s=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m
base=load(G/'cross26_composite_adoption_candidate_v1/formal.py','_frozen_current0_formal_functions')
preparation=load(PREP/'controller.py','_frozen_original63_preparation')
S,L,AXIS,EVENT,TOTAL=base.S,base.L,base.AXIS,base.EVENT,base.TOTAL
changes=base.changes
ROOT_STATUS='ROOT_CROSS26_COMPOSITE_FULL_SCOPE_STRUCTURE_AND_FIXED_CASES_ADOPTED_NOT_USABLE_FACTOR'


def scope_contract(job,root,request,gold,samples,queue,plan,full,ready):
 """Pure semantic checks, independently fixture-tested; files/native evidence checked by collect."""
 expected=dict(year=job['year'],bucket=job['bucket']);need(job['bucket']in range(1,64) and job['year']=='2011' and job['scope']==f"cross26.{job['bucket']:02d}.2011",'ORIGINAL63_TASK_ONLY')
 need(root['status']==ROOT_STATUS and all(root['scope'][k]==v for k,v in expected.items()) and request['scope']==plan['scope']==full['scope']==root['scope'],'EXACT_SCOPE_NOT_OTHER_BUCKET_YEAR')
 need(queue['scope']==job['scope'] and queue['validated_prefix_groups']==[] and queue['original_failed_prefix_reused'] is False,'FRESH_SCOPE_NO_FAILED_PREFIX')
 need(len(gold['values'])==gold['sample_count']==samples['sample_count']==queue['sample_count']==full['independent_samples']==root['prespecified_state_samples'],'ACTUAL_GOLD_SAMPLE_COUNT_NOT312')
 sample_keys=[tuple(x['key'])for x in samples['samples']];gold_keys=[tuple(x['key'])for x in gold['values']]
 need(len(sample_keys)>0 and len(sample_keys)==len(set(sample_keys)) and len(gold_keys)==len(set(gold_keys)) and set(sample_keys)==set(gold_keys),'EXACT_PRESPEC_GOLD_COORDINATES')
 need(job['keys']==queue['keys']==plan['expected_keys']==full['full_keys']==ready['keys']==root['keys'] and sum(ready['states'].values())==job['keys'] and full['states']==ready['states']==root['states'],'ORIGINAL_PLANNED_KEYS_AND_ACTUAL_STATES')
 need(full['status']=='passed' and full['complete'] is True and full['differences']==0 and ready['sources']==26,'ORIGINAL_FULL_CHECK_ALL_KEYS_CASES')
 need(root['finite_arithmetic_sample_cases']==root['accepted_usable_factor_definitions']==0 and root['all_keys_independent_arithmetic'] is False and root['full_reference_pool_confirmed'] is False and root['efficacy_authorized'] is False,'HONEST_STATE_ONLY_NO_USABLE_OR_ALL_ARITHMETIC')
 return len(gold_keys)


def native_contract(binding,collection):
 plan=doc(binding['collect_plan']);l=doc(binding['collect_launch']);e=doc(binding['collect_exit']);wrapper=Path(binding['collect_plan_ref_file']);target=Path(binding['collect_target'])
 argv=[str(G.parents[1]/'.venv-qlib/bin/python'),'-B','-u',str(V/'execution.py'),'collect',str(wrapper),str(target)]
 need(wrapper.is_absolute() and target.is_absolute() and json.loads(wrapper.read_text())==binding['collect_plan'] and l['argv']==argv,'EXACT_FULLCOLLECT_NATIVE_ENTRY_PLAN_TARGET')
 need(e['source']=='OWN_SUBPROCESS_WAIT' and e['native_exit']==0 and e['reason'] is None and e['pid']==l['pid']==collection['metadata_merge_pid'] and e['identity']==l['identity'] and l['rss_cap']==1<<30 and e['peak_sampled_rss']<=1<<30,'ACTUAL_COLLECT_WAIT_IDENTITY_BUDGET')
 need(binding['collection']==pin(target/'COMPOSITE_COLLECTION.json') and Path(collection['full_check']['path'])==target/'FULL_CHECK.json','COLLECTED_FULLCHECK_OWNER')
 need(binding['code_release']==pin(V/'RELEASE.json'),'EXACT_V6_COLLECT_CODE_RELEASE')
 for ref in doc(binding['code_release'])['pins']:checked(ref)
 return plan,target


def member_contract(collection,groups,ready,target):
 original=[ref for proof in groups for ref in proof['pairs']];mappings=collection['source_member_mapping'];merged=ready['files']
 key=lambda r:(r['path'],r['bytes'],r['sha256'])
 need(len(original)==len({r['path']for r in original}) and len(merged)==len({r['path']for r in merged}) and len(original)==len(merged)==len(mappings),'EXACT_UNIQUE_FULL_MEMBER_COUNT')
 need(Counter(map(key,original))==Counter(key(x['original'])for x in mappings) and merged==[x['merged']for x in mappings],'COMPLETE_ORIGINAL_TO_MERGED_MAPPING')
 for item in mappings:
  a,b=item['original'],item['merged'];need(a['bytes']==b['bytes'] and a['sha256']==b['sha256'] and Path(a['path']).name==Path(b['path']).name and Path(b['path']).parent==target/'pairs','EXACT_SOURCE_MEMBER_HASH_NAME_OWNER');checked(a);checked(b)


def collect(task):
 for ref in doc(pin(H/'RELEASE.json'))['pins']:checked(ref)
 job=preparation.original.job(task);slot=H/'scopes'/task;binding_path=slot/'ROOT_BINDING.json'
 if not binding_path.exists():return None
 binding=doc(pin(binding_path));root=doc(binding['root']);need(root==binding['root_document'] and Path(binding['root']['path'])==slot/'ROOT_FULL_SCOPE_ACCEPTANCE.json','EXACT_SCOPE_ROOT_FILE_DOCUMENT')
 own=Path(job['owner']);r=doc(pin(own/'REQUEST.json'));gold=doc(pin(own/'GOLD_READY.json'));samples=doc(pin(own/'PRESPECIFIED_SAMPLES.json'));qa=doc(pin(own/'INPUT_QA.json'));capsule=doc(pin(own/'shared_market/INPUT_READY.json'))
 collection=doc(binding['collection']);plan,target=native_contract(binding,collection);queue=doc(binding['scope_queue']);full=doc(collection['full_check']);ready=collection['composite']
 need(collection['status']=='FULL_COMPOSITE_ORIGINAL_STRUCTURE_AND_FIXED_SAMPLES_PENDING_ROOT_ADOPTION' and collection['original_failure_not_relabelled'] is True,'EXACT_COMPOSITE_NOT_SINGLE_COMPUTE')
 need(plan['request']==queue['request']==pin(own/'REQUEST.json') and plan['gold']==queue['gold']==pin(own/'GOLD_READY.json') and plan['shared_manifest']==pin(own/'shared_market/INPUT_READY.json') and ready['request']==plan['request'] and ready['shared_manifest']==plan['shared_manifest'],'EXACT_ORIGINAL_SCOPE_SOURCE_PATHS')
 need(qa['capsule']==plan['shared_manifest'] and capsule['request']==plan['request'] and capsule['model']==r['input'],'EXACT_YEAR_INPUT_QA_SOURCE')
 need(gold['request']==plan['request'] and gold['sample_plan']==pin(own/'PRESPECIFIED_SAMPLES.json') and gold['input_capsule']==plan['shared_manifest'] and gold['adapter']==pin(own/'build_expected.py') and gold['input_qa']==pin(own/'INPUT_QA.json') and gold['production_operators_imported'] is False and gold['production_factor_results_opened'] is False,'ORIGINAL_INDEPENDENT_GOLD_PROVENANCE')
 # Actual original metadata/bind/oracle/promotion native evidence; no factor or oracle rerun.
 prepared_path=PREP/'prepared'/(task+'.json');need(binding['preparation']==pin(prepared_path),'ACTUAL_PREPARATION_OWNER')
 prepared=doc(binding['preparation']);need(prepared['scope']==task and prepared['planned_keys']==job['keys'] and prepared['sample_count']==gold['sample_count'],'PREPARATION_SCOPE_KEYS_SAMPLES')
 for ref in prepared['evidence']:checked(ref)
 for phase in preparation.PHASES:
  d=PREP/'native'/task;preparation.original.native(d,phase,preparation.phase_argv(task,phase));receipt=doc(pin(d/(phase+'.EVIDENCE.json')))
  need(receipt['launch']==pin(d/(phase+'.launch.json')) and receipt['exit']==pin(d/(phase+'.exit.json')) and receipt['outputs']==preparation.phase_outputs(task,phase),'EXACT_ORIGINAL_PREPARATION_PHASE_CLOSURE')
 need(gold['independent_launch']==pin(PREP/'native'/task/'expected.launch.json') and gold['independent_exit']==pin(PREP/'native'/task/'expected.exit.json'),'GOLD_ACTUAL_NATIVE_EXPECTED_RECEIPTS')
 count=scope_contract(job,root,r,gold,samples,queue,plan,full,ready)
 for field in ['collection','collect_plan','collect_launch','collect_exit','scope_queue','preparation','code_release']:need(root[field]==binding[field],'ROOT_EXACT_EVIDENCE_CHAIN:'+field)
 for ref in plan['source_pins']:checked(ref)
 _,total=inventory(r,[0]);expected=list(range(0,total,8));need(queue['full_output_endpoints']==total and queue['full_offsets']==plan['full_offsets']==expected,'ORIGINAL_MASK_FULL_OFFSET_AXIS')
 need(len(plan['validated_groups'])==len(queue['jobs']) and plan['validated_groups']==ready['actual_native_provenance'],'EXACT_ALL_NATIVE_GROUPS')
 proofs=[];seen=[]
 for item,segment in zip(plan['validated_groups'],queue['jobs'],strict=True):
  proof=doc(item['proof']);collect_receipt(item,proof,doc(item['check_exit']),doc(item['check_launch']));sp=doc(segment['plan']);part=doc(proof['partial_check'])
  need(proof['kind']=='NEW_NATIVE_SEGMENT' and proof['request']==plan['request']==sp['request'] and proof['gold']==plan['gold']==sp['gold'] and proof['scope']==r['scope'] and proof['offsets']==segment['offsets']==sp['offsets'] and proof['keys']==segment['expected_keys'] and proof['full_output_endpoints']==total and part['independent_samples']==segment['sample_count'],'SEGMENT_SCOPE_NATIVE_KEYS_CASES_NOT_FAILED_PREFIX')
  proofs.append(proof);seen+=proof['offsets']
 need(sorted(seen)==expected and len(seen)==len(set(seen)) and sum(p['keys']for p in proofs)==job['keys'] and sum(doc(p['partial_check'])['independent_samples']for p in proofs)==count,'DISJOINT_COMPLETE_SCOPE_AND_ALL_FIXED_CASES')
 member_contract(collection,proofs,ready,target);full_scope_output_budget(r,ready['files'])
 return dict(task=task,evidence=binding['root'],root_document=root,keys=job['keys'],states=root['states'],prespecified_cases=count)


def plan(task):
 record=collect(task);before=S.snapshot(S.CTL);added,after=changes(S.CTL,before,[record]if record else[])
 if added:need(changes(S.CTL,{'raw':after},[record])==([],{}),'ORIGINAL_IDEMPOTENT_POST_REPLAY')
 return dict(status='READONLY_ORIGINAL63_COMPOSITE_POST_PLAN',task=task,waiting_root_binding=record is None,eligible=added,official_write=False)


def post_for_controller(task):
 # Same original function code object and original sharedlock/recovery/commit; only scoped collect parameter.
 collect_one=lambda:collect(task)
 fn=FunctionType(base.single.post_for_controller.__code__,base.single.post_for_controller.__globals__|dict(collect=collect_one,changes=changes,AXIS=AXIS),base.single.post_for_controller.__name__)
 return fn()
