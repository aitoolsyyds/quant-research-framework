"""Original63 metadata/oracle code objects + frozen V6 segment service; no new scheduler/math."""
from pathlib import Path
from types import FunctionType
import importlib.util,json,sys,os,fcntl,ast
H=Path(__file__).absolute().parent;G=H.parent;OLD=G/'cross26_2011_remaining_queue_v1';V=G/'cross26_block_continuation_candidate_v6';SEG=G/'cross26_2011_remaining_segments_v1'
sys.path.insert(0,str(V))
from adapter import pin,checked
from pair_validation import doc,need,inventory
from receipts import segment_invocation,collect_receipt

def load(path,name):
 s=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m
original=load(OLD/'controller.py','_frozen_original63_controller');service=load(SEG/'run.py','_existing_segment_service')
PHASES=('metadata','bind','expected','promotion')

def save(p,r):
 p.parent.mkdir(parents=True,exist_ok=True)
 with p.open('x')as f:json.dump(r,f,ensure_ascii=False,indent=2)
 return pin(p)

def reuse(fn,extra):return FunctionType(fn.__code__,fn.__globals__|extra,fn.__name__,fn.__defaults__,fn.__closure__)
# Exact original arithmetic-free phase implementations, original jobs/owner list retained.
phase_argv=reuse(original.argv,dict(H=H))
phase_dispatch=reuse(original.dispatcher,dict(H=H))
phase_outputs=reuse(original.phase_outputs,dict(H=H))
make_validation=reuse(service.make_validation,dict(H=H))
supervisor_factory=reuse(service.phase_supervisor,dict(H=H))

def input_gate():
 own=original.FIRST;r,b=original.entry().context(own);qa=doc(pin(own/'INPUT_QA.json'));cp=doc(pin(own/'shared_market/INPUT_READY.json'));e=doc(qa['prepare_exit']);l=doc(pin(Path(qa['prepare_exit']['path']).with_name('prepare.launch.json')))
 need(qa['capsule']==pin(own/'shared_market/INPUT_READY.json') and cp['request']==b['request'] and e['source']=='OWN_SUBPROCESS_WAIT' and e['native_exit']==0 and e['reason'] is None and e['pid']==l['pid'] and e['identity']==l['identity'] and l['rss_cap']==1<<30,'EXISTING_FULL_YEAR_INPUT_NATIVE_QA_ONLY')
 return dict(input_qa=pin(own/'INPUT_QA.json'),capsule=pin(own/'shared_market/INPUT_READY.json'),prepare_exit=qa['prepare_exit'],bucket00_factor_completion_required=False)

def verify_release():
 for ref in doc(pin(H/'RELEASE.json'))['pins']:checked(ref)

def dispatch(kind,task):
 need(kind in PHASES,'PREPARATION_ONLY_NO_MONOLITHIC_COMPUTE_OR_CHECK');original.job(task);input_gate();return phase_dispatch(kind,task)

def prepare_one(task,supervisor):
 row=original.job(task);native_dir=H/'native'/task;done=H/'prepared'/(task+'.json')
 outputs=[]
 for phase in PHASES:
  status=original.receipt_state(native_dir,phase);need(status!='INTERRUPTED_NO_AUTO_RETRY','PRESERVE_INTERRUPTED_OR_PARTIAL_PREP')
  if status=='FRESH':supervisor.EXACT_ARGV=phase_argv(task,phase);supervisor.phase(task,phase)
  original.native(native_dir,phase,phase_argv(task,phase));refs=phase_outputs(task,phase);outputs+=refs
  receipt=native_dir/(phase+'.EVIDENCE.json');r=dict(outputs=refs,launch=pin(native_dir/(phase+'.launch.json')),exit=pin(native_dir/(phase+'.exit.json')))
  if receipt.exists():need(doc(pin(receipt))==r,'PREP_EVIDENCE_DRIFT')
  else:save(receipt,r)
  outputs.extend([r['launch'],r['exit'],pin(receipt)])
 own=Path(row['owner']);gold=doc(pin(own/'GOLD_READY.json'));samples=doc(pin(own/'PRESPECIFIED_SAMPLES.json'))
 need(gold['sample_count']==len(gold['values'])==samples['sample_count'],'ORIGINAL_SCOPE_ACTUAL_SAMPLE_COUNT')
 result=dict(status='ORIGINAL_METADATA_YEARINPUT_INDEPENDENT_GOLD_READY_NOT_FACTOR_COMPUTE',scope=task,planned_keys=row['keys'],sample_count=gold['sample_count'],evidence=outputs,year_input_adoption=input_gate(),quote_prepare_calls=0,factor_calls=0,formal_credit=0)
 if done.exists():need(doc(pin(done))==result,'EXACT_PRIOR_PREPARATION')
 else:save(done,result)
 return result

def segment_plans(task,target):
 """After original promotion only; source samplecount and endpoint membership remain scope-specific."""
 verify_release();row=original.job(task);done=doc(pin(H/'prepared'/(task+'.json')));need(done['scope']==task,'OWN_PREPARATION_RECEIPT')
 for ref in done['evidence']:checked(ref)
 own=Path(row['owner']);r,b=original.entry().context(own);gold=doc(pin(own/'GOLD_READY.json'));samples=doc(pin(own/'PRESPECIFIED_SAMPLES.json'));need(len(gold['values'])==gold['sample_count']==samples['sample_count'],'ACTUAL_ORIGINAL_GOLD_SAMPLE_AXIS')
 _,total=inventory(r,[0]);offsets=list(range(0,total,8));blocks,_=inventory(r,offsets)
 import numpy as np
 with np.load(checked(r['input']['output_mask']),allow_pickle=False)as m:
  counts={str(d):26*sum(int(n)%64==row['bucket'] and state==1 for n,state in zip(m['native'],states,strict=True))for d,states in zip(m['observations'].tolist(),m['state'],strict=True)}
 target=Path(target);need(target.is_absolute() and not target.exists(),'EXCLUSIVE_FRESH_SEGMENT_SCOPE_OWNER');target.mkdir(parents=True)
 # Scope-specific immutable input pointer closure; no new quote preparation.
 capsule=doc(pin(own/'shared_market/INPUT_READY.json'))
 source_input_closure=save(target/'INPUT_CLOSURE.json',dict(scope=r['scope'],request=pin(own/'REQUEST.json'),input_qa=pin(own/'INPUT_QA.json'),shared_manifest=pin(own/'shared_market/INPUT_READY.json'),declared_scope_input=r['input'],declared_shared_files=capsule['files'],year_input_reuse=capsule['year_input_reuse'],source_bindings=r['source_bindings'],raw_quote_recomputed=False,not_a_new_raw_input_numeric_audit=True))
 base=doc(pin(G/'cross26_2011_failed_prefix_validation_plan_v3/PLAN.json'));sources={ref['path']:ref for ref in doc(base['original_input_closure'])['verified_source_control_pins'] if not(ref['path'].endswith('TERMINAL_FAILED.json') or '/native/'in ref['path']and '/compute.'in ref['path'] or ref['path'].endswith('ROOT_CROSS2011_POST_FAILURE_INVENTORY_V1.json'))}
 sources[source_input_closure['path']]=source_input_closure
 # Old failedprefix refs are historical source closure only, not an inherited computation group.
 for ref in doc(pin(own/'SCOPE_RELEASE.json'))['pins']+[pin(own/'SCOPE_RELEASE.json'),pin(own/'REQUEST.json'),pin(own/'GOLD_READY.json'),pin(own/'INPUT_QA.json'),pin(own/'shared_market/INPUT_READY.json'),pin(H/'prepared'/(task+'.json')),pin(H/'RELEASE.json')]:sources[ref['path']]=ref
 producer=next(ref for ref in sources.values()if ref['path'].endswith('/other39_cross26/run.py'));checker=next(ref for ref in sources.values()if ref['path'].endswith('/other39_cross26/check.py'));jobs=[]
 for index in range(0,len(offsets),2):
  selected=offsets[index:index+2];name='_'.join(f'{i:03d}'for i in selected);owner=target/'segments'/name;owner.mkdir(parents=True);out=owner/'output';wrapper=owner/'PLAN_REF.json';argv=[str(G.parents[1]/'.venv-qlib/bin/python'),'-B','-u',str(V/'execution.py'),'segment',str(wrapper),str(out)];days=[d for i in selected for d in blocks[i]];cases=[x['key']for x in gold['values']if x['key'][0]in days]
  inv=dict(kind='DIRECT_CLI_SEGMENT',program=pin(V/'execution.py'),release=pin(V/'RELEASE.json'),plan_ref_file=str(wrapper),target=str(out),expected_segment_argv=argv,runtime_binding=base['validation_invocation']['runtime_binding'],expected_runtime_argv=[base['validation_invocation']['expected_runtime_argv'][0]]+argv[1:])
  plan=dict(scope=r['scope'],request=pin(own/'REQUEST.json'),gold=pin(own/'GOLD_READY.json'),shared_manifest=pin(own/'shared_market/INPUT_READY.json'),original_input_closure=source_input_closure,historical_source_code_closure=base['original_input_closure'],source_pins=list(sources.values()),producer=producer,checker=checker,rss_bytes=1<<30,threads=2,output_bytes=256<<20,offsets=selected,execution_invocation=inv,full_output_endpoints=total,selected_endpoint_dates=days,prespecified_sample_keys=cases,expected_keys=int(sum(counts[d]for d in days)))
  pref=save(owner/'PLAN.json',plan);save(wrapper,pref);jobs.append(dict(id=name,directory=str(owner),plan=pref,offsets=selected,expected_keys=plan['expected_keys'],sample_count=len(cases)))
 need(sum(j['expected_keys']for j in jobs)==row['keys'] and sum(j['sample_count']for j in jobs)==gold['sample_count'],'CLOSED_SCOPE_KEYS_AND_ACTUAL_SAMPLES')
 q=dict(scope=task,request=pin(own/'REQUEST.json'),gold=pin(own/'GOLD_READY.json'),jobs=jobs,full_offsets=offsets,full_output_endpoints=total,keys=row['keys'],sample_count=gold['sample_count'],validated_prefix_groups=[],original_failed_prefix_reused=False,year_input_reuse=True,formal_credit=0);save(target/'QUEUE.json',q);return q

def validated_job(q,job,item):
 proof=doc(item['proof']);collect_receipt(item,proof,doc(item['check_exit']),doc(item['check_launch']));sp=doc(job['plan']);receipt=doc(proof['partial_check'])
 need(proof['request']==q['request']==sp['request'] and proof['gold']==q['gold']==sp['gold'] and proof['scope']==sp['scope'] and proof['offsets']==job['offsets'] and proof['keys']==job['expected_keys'] and proof['full_output_endpoints']==q['full_output_endpoints'] and receipt['independent_samples']==job['sample_count'],'EXACT_SEGMENT_JOB_SCOPE_KEY_SAMPLE_PROVENANCE')
 return proof

def run_segments(selection,supervisor):
 """One ROOT-selected fresh scope, serial segment native phases; no prefix or fake monolith."""
 q=doc(selection['scope_queue']);need(q['scope']==selection['scope'] and q['validated_prefix_groups']==[] and q['original_failed_prefix_reused'] is False,'FRESH_SCOPE_NO_FAILED_PREFIX')
 original.job(q['scope']);chosen=selection['allowed_segments'];need(chosen and chosen==[j['id']for j in q['jobs'][:len(chosen)]],'ROOT_CONTIGUOUS_FACTOR_SELECTION')
 groups=[]
 for job in q['jobs'][:len(chosen)]:
  owner=Path(job['directory']);done=owner/'COMPLETED.json';task=q['scope']+'.segment.'+job['id'];d=H/'native'/task
  if done.exists():
   item=doc(pin(done))['validated_group'];validated_job(q,job,item);groups.append(item);continue
  plan=doc(job['plan']);need(not d.exists() and not Path(plan['execution_invocation']['target']).exists(),'NO_RETRY_PRIOR_FACTOR_NATIVE_OR_PARTIAL')
  supervisor.EXACT_ARGV=segment_invocation(plan,job['plan']);supervisor.phase(task,'compute')
  launch=pin(d/'compute.launch.json');exit=pin(d/'compute.exit.json');ready=doc(pin(Path(plan['execution_invocation']['target'])/'SEGMENT_READY.json'))
  from execution import full_scope_output_budget
  files=[ref for group in groups for ref in doc(group['proof'])['pairs']]+ready['files'];full_scope_output_budget(doc(plan['request']),files)
  vpref,argv=make_validation(job,launch,exit);supervisor.EXACT_ARGV=argv;supervisor.phase(task,'check')
  vp=doc(vpref);item=dict(proof=pin(Path(vp['validation_invocation']['target'])/'PAIR_VALIDATION.json'),validation_plan=vpref,expected_validation_argv=argv,check_launch=pin(d/'check.launch.json'),check_exit=pin(d/'check.exit.json'))
  proof=validated_job(q,job,item)
  save(done,dict(status='SEGMENT_NATIVE_AND_ORIGINAL_PARTIAL_CHECK_PASSED_NOT_FULL_SCOPE',validated_group=item));groups.append(item)
 return dict(scope=q['scope'],validated_groups=groups,whole_scope_collected=False,monolithic_compute_success_claimed=False,formal_credit=0)

def full_collect_plan(scope_queue,target):
 q=doc(scope_queue);need(q['validated_prefix_groups']==[] and q['original_failed_prefix_reused'] is False,'NO_FAKE_PREFIX_FULLCOLLECT');groups=[];seen=[];keys=0;samples=0
 for job in q['jobs']:
  item=doc(pin(Path(job['directory'])/'COMPLETED.json'))['validated_group'];proof=validated_job(q,job,item);groups.append(item);seen+=proof['offsets'];keys+=proof['keys'];samples+=doc(proof['partial_check'])['independent_samples']
 need(sorted(seen)==q['full_offsets'] and len(seen)==len(set(seen)) and keys==q['keys'] and samples==q['sample_count'],'FULL_FRESH_SCOPE_OFFSET_KEY_SAMPLE_UNION')
 first=doc(q['jobs'][0]['plan']);target=Path(target);need(target.is_absolute() and not target.exists(),'NEW_FULLCOLLECT_OWNER');target.mkdir(parents=True)
 plan={k:first[k]for k in ['scope','request','gold','shared_manifest','original_input_closure','producer','checker','rss_bytes','threads','output_bytes','source_pins']};plan.update(validated_groups=groups,expected_keys=keys,expected_sample_count=samples,full_offsets=q['full_offsets'],single_native_compute_success_claimed=False)
 pref=save(target/'COLLECT_PLAN.json',plan);wrapper=target/'COLLECT_PLAN_REF.json';save(wrapper,pref);argv=[str(G.parents[1]/'.venv-qlib/bin/python'),'-B','-u',str(V/'execution.py'),'collect',str(wrapper),str(target/'full_collection')]
 return save(target/'COLLECT_DISPATCH.json',dict(scope=q['scope'],collect_plan=pref,argv=argv,formal_credit=0))

def main():
 need(sys.argv[1:]in[['prep'],['factor'],['fullcheck']],'ROOT_SELECTED_PREP_FACTOR_OR_FULLCHECK_ONLY');mode=sys.argv[1];verify_release();release=doc(json.loads((H/f'ROOT_{mode.upper()}_RELEASE_REF.json').read_text()));need(release['candidate_release']==pin(H/'RELEASE.json'),'ROOT_CANDIDATE_PIN')
 sup=supervisor_factory(checked(doc(pin(H/'CONFIG.json'))['supervisor']))
 with(H/(mode+'.lock')).open('a')as lock:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
  for key in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS','ARROW_NUM_THREADS']:os.environ[key]='2'
  if mode=='prep':
   input_gate()
   for task in release['selected_scopes']:prepare_one(task,sup)
  elif mode=='factor':run_segments(release,sup)
  else:
   dispatch=doc(release['collect_dispatch']);plan=doc(dispatch['collect_plan']);wrapper=Path(dispatch['argv'][-2]);target=Path(dispatch['argv'][-1])
   need(json.loads(wrapper.read_text())==dispatch['collect_plan'] and dispatch['argv']==[str(G.parents[1]/'.venv-qlib/bin/python'),'-B','-u',str(V/'execution.py'),'collect',str(wrapper),str(target)] and not target.exists(),'EXACT_ORIGINAL_FULLCHECK_DISPATCH')
   original.job(dispatch['scope']);sup.EXACT_ARGV=dispatch['argv'];sup.phase(dispatch['scope']+'.composite.fullcheck','check')
if __name__=='__main__':main()
