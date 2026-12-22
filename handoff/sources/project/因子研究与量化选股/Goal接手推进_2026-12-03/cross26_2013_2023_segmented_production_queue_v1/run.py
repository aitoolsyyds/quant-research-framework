"""One lane across immutable yearly segment plans; original compute/check/fullcollector."""
from pathlib import Path
import json,sys,os,fcntl,time
import bridge as B
H=B.H

def full_result(y):
 owner=H/'years'/y;dispatch=B.doc(B.pin(owner/'fullcheck_plan/COLLECT_DISPATCH.json'));resultref=B.pin(Path(dispatch['argv'][-1])/'COMPOSITE_COLLECTION.json');result=B.doc(resultref);check=B.doc(result['full_check']);task=B.task(y)+'.composite.fullcheck';d=owner/'native'/task;l=B.doc(B.pin(d/'check.launch.json'));e=B.doc(B.pin(d/'check.exit.json'));a=B.adoption(y)
 B.need(e['source']=='OWN_SUBPROCESS_WAIT'and e['native_exit']==0 and e['reason']is None and e['pid']==l['pid']==result['metadata_merge_pid']and e['identity']==l['identity']and l['argv']==dispatch['argv']and l['rss_cap']==1<<30 and e['peak_sampled_rss']<=1<<30 and check['complete']is True and check['differences']==0 and check['full_keys']==a['keys']and check['independent_samples']==a['sample_count'],'ACTUAL_YEAR_FULLCOLLECT_NATIVE0_FULLGRID_GOLD')
 for item in result['source_member_mapping']:
  B.checked(item['original']);B.checked(item['merged'])
 return dict(year=y,status='FULL_SCOPE_ORIGINAL_STRUCTURE_GOLD_NATIVE0_WAIT_ROOT_NO_POST',collection=resultref,collect_plan=dispatch['collect_plan'],native=dict(launch=B.pin(d/'check.launch.json'),exit=B.pin(d/'check.exit.json')),keys=a['keys'],samples=a['sample_count'],input_source_binding=B.pin(H/'sources'/y/'INPUT_SOURCE_BINDING.json'),input_provenance_kind=a['input_provenance_kind'],original_prepare_exit=a['original_prepare_exit'],single_native_compute0_claimed=False,formal_credit=0)

def advance(y):
 owner=H/'years'/y;done=owner/'ACCEPTED_SCOPE.json';qref=B.pin(H/'plans'/y/'QUEUE.json');q=B.doc(qref);a=B.adoption(y);B.need(q['request']==a['request']and q['gold']==a['gold']and q['keys']==a['keys']and q['sample_count']==a['sample_count']and q['validated_prefix_groups']==[],'EXACT_YEAR_QUEUE_WITH_NEW_GOLD')
 if done.exists():
  result=full_result(y);B.need(B.doc(B.pin(done))==result,'ACCEPTED_SCOPE_REPLAY_DRIFT');return result
 run,sup=B.runner(y);selection=dict(scope=q['scope'],scope_queue=qref,allowed_segments=[j['id']for j in q['jobs']]);run(selection,sup)
 dispatchref=B.full_collect_plan(qref,owner/'fullcheck_plan');dispatch=B.doc(dispatchref);sup.EXACT_ARGV=dispatch['argv'];sup.phase(B.task(y)+'.composite.fullcheck','check');result=full_result(y);B.save(done,result);return result

def preflight():
 B.verify();plan=B.doc(B.pin(H/'PLAN.json'))
 for y in B.YEARS:
  a=B.adoption(y);q=B.doc(B.pin(H/'plans'/y/'QUEUE.json'));B.need(q['request']==a['request']and q['gold']==a['gold']and q['keys']==a['keys'],'EXACT_EXISTING_YEAR_PLAN')
 return dict(status='ELEVEN_YEAR_PRODUCTION_PLAN_STATIC_NOT_FACTOR_PASS',years=list(B.YEARS),keys=plan['keys'],samples=plan['samples'],production_calls=0,formal_credit=0)

def main():
 B.need(sys.argv[1:]in [['preflight'],['pilot'],['continue']],'EXPLICIT_PRODUCTION_QUEUE_MODE');p=preflight();mode=sys.argv[1]
 if mode=='preflight':print(json.dumps(p));return
 release=B.doc(B.pin(H/'ROOT_SELECTION.json'));B.need(release['release']==B.pin(H/'RELEASE.json')and release['plan']==B.pin(H/'PLAN.json')and release['status']=='ROOT_CROSS26_YEARLY_SEGMENTED_QUEUE_SELECTED','EXACT_ROOT_CANDIDATE_SELECTION');years=['2013']if mode=='pilot'else list(B.YEARS);B.need(release['years']==years,'EXACT_ROOT_YEAR_SELECTION')
 if mode=='continue':
  a=B.doc(B.pin(H/'ROOT_PILOT_ADOPTION.json'));B.need(a['status']=='ROOT_CROSS2013_FULL_SCOPE_ADOPTED_CONTINUE_YEARLY_QUEUE'and a['accepted_scope']==B.pin(H/'years/2013/ACCEPTED_SCOPE.json')and a['release']==B.pin(H/'RELEASE.json'),'ROOT_ACTUAL_PILOT_ADOPTION')
 with(H/'queue.lock').open('a')as lock:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB);B.need(not(H/'FAILED.json').exists(),'FAILED_QUEUE_NO_AUTORETRY');records=[]
  for k in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS','ARROW_NUM_THREADS']:os.environ[k]='2'
  try:
   for y in years:records.append(advance(y));(H/'PROGRESS.json').write_text(json.dumps(dict(years=len(records),keys=sum(r['keys']for r in records),records=records,formal_credit=0),indent=2))
   B.save(H/('PILOT_TERMINAL.json'if mode=='pilot'else'TERMINAL.json'),dict(status='YEARLY_SEGMENTED_FULLCHECKS_WAIT_ROOT_NO_POST',records=records,formal_credit=0))
  except BaseException as e:B.save(H/'FAILED.json',dict(error=repr(e),records=records,retry=False,formal_credit=0));raise
if __name__=='__main__':main()
