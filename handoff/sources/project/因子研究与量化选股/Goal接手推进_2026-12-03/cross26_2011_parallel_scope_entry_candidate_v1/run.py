"""One ROOT-selected scope per process; exact frozen controller functions, no scheduler."""
from pathlib import Path
from contextlib import contextmanager
import importlib.util,json,sys,fcntl,os,time
H=Path(__file__).absolute().parent;G=H.parent;CROOT=G/'cross26_2011_segmented_controller_candidate_v1';V=G/'cross26_block_continuation_candidate_v6'
sys.path.insert(0,str(V))
from adapter import pin,checked
from pair_validation import doc,need
spec=importlib.util.spec_from_file_location('_frozen63_scope_entry',CROOT/'controller.py');C=importlib.util.module_from_spec(spec);spec.loader.exec_module(C)
run_segments=C.run_segments
supervisor_factory=C.supervisor_factory


def selection_contract(registry,selection_ref,selection,queue):
 need(registry['schema']=='ROOT_UNIQUE_CROSS2011_SCOPE_DISPATCH_V1' and registry['candidate_release']==pin(H/'RELEASE.json'),'ROOT_DISPATCH_CANDIDATE')
 cap=registry['max_new_lanes'];entries=registry['entries']
 need(type(cap)is int and 1<=cap<=2 and 1<=len(entries)<=cap,'BOUNDED_ROOT_NEW_LANES')
 scopes=[e['scope']for e in entries];slots=[e['slot']for e in entries]
 need(not(set(scopes)&{'cross26.00.2011','cross26.01.2011'}),'EXCLUDE_ACTIVE_BUCKET00_AND01')
 need(len(scopes)==len(set(scopes)) and len(slots)==len(set(slots)) and all(type(n)is int and 0<=n<cap for n in slots),'UNIQUE_SCOPE_AND_SLOT_DISPATCH')
 matches=[e for e in entries if e['selection']==selection_ref];need(len(matches)==1,'EXACT_ROOT_SELECTED_PLAN_PIN');entry=matches[0]
 need(entry['scope']==selection['scope']==queue['scope'],'DISPATCH_SELECTION_QUEUE_SCOPE')
 job=C.original.job(selection['scope']);need(job['bucket']not in {0,1} and job['year']=='2011','EXCLUDE_ACTIVE_BUCKET00_AND01')
 need(entry['source_owner']==job['owner'] and entry['scope_queue']==selection['scope_queue'] and selection['candidate_release']==pin(CROOT/'RELEASE.json'),'EXACT_ORIGINAL_OWNER_CONTROLLER_QUEUE')
 need(queue['request']['path']==str(Path(job['owner'])/'REQUEST.json') and queue['gold']['path']==str(Path(job['owner'])/'GOLD_READY.json') and queue['keys']==job['keys'] and queue['validated_prefix_groups']==[] and queue['original_failed_prefix_reused'] is False,'INDEPENDENT_SCOPE_SOURCE_NO_PREFIX')
 allowed=selection['allowed_segments'];need(allowed and allowed==[j['id']for j in queue['jobs'][:len(allowed)]],'ROOT_EXACT_CONTIGUOUS_SEGMENT_SELECTION')
 need(sum(j['expected_keys']for j in queue['jobs'])==queue['keys'] and sum(j['sample_count']for j in queue['jobs'])==queue['sample_count'],'SCOPE_SPECIFIC_KEYS_AND_GOLD_CASES')
 queues=[str(Path(e['scope_queue']['path']).parent)for e in entries];need(len(queues)==len(set(queues)),'DISJOINT_SCOPE_QUEUE_OWNERS')
 return entry,job


@contextmanager
def lease(path):
 path.parent.mkdir(parents=True,exist_ok=True)
 with path.open('a')as f:
  fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB)
  try:yield
  finally:fcntl.flock(f,fcntl.LOCK_UN)


def main():
 need(len(sys.argv)==2,'EXACT_SELECTION_REF_FILE_CLI')
 wrapper=Path(sys.argv[1]);need(wrapper.is_absolute() and wrapper.resolve()==wrapper and not wrapper.is_symlink(),'EXACT_OWNED_SELECTION_WRAPPER_PATH')
 for ref in doc(pin(H/'RELEASE.json'))['pins']:checked(ref)
 C.verify_release()
 registry_ref=json.loads((H/'ROOT_DISPATCH_REGISTRY_REF.json').read_text());registry=doc(registry_ref);selection_ref=json.loads(wrapper.read_text());selection=doc(selection_ref);queue=doc(selection['scope_queue'])
 entry,job=selection_contract(registry,selection_ref,selection,queue)
 need(entry['selection_ref_file']==pin(wrapper),'ROOT_EXACT_SELECTION_REF_WRAPPER')
 with lease(H/'leases'/f"slot_{entry['slot']}.lock"),lease(H/'leases'/(entry['scope']+'.lock')):
  prepared=doc(pin(CROOT/'prepared'/(entry['scope']+'.json')));need(prepared['scope']==entry['scope'] and prepared['planned_keys']==queue['keys'] and prepared['sample_count']==queue['sample_count'],'EXACT_INDEPENDENT_SCOPE_PREPARATION')
  for ref in prepared['evidence']:checked(ref)
  need(queue['request']==pin(Path(job['owner'])/'REQUEST.json') and queue['gold']==pin(Path(job['owner'])/'GOLD_READY.json'),'EXACT_IMMUTABLE_SCOPE_SOURCE')
  source=doc(queue['request']);need(source['scope']['candidates']==21052 and source['caps']['rss_bytes']==1<<30 and source['caps']['threads']==2 and source['caps']['output_bytes']==256<<20,'UNCHANGED_FULL_REFERENCE_AND_RESOURCE_CONTRACT')
  # OriginalH native paths remain unchanged; only admission lease is scope/slot-specific.
  sup=supervisor_factory(checked(doc(pin(CROOT/'CONFIG.json'))['supervisor']))
  for name in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS','ARROW_NUM_THREADS']:os.environ[name]='2'
  stamp=str(time.time_ns());attempt=H/'attempts'/(entry['scope']+'_'+stamp);attempt.mkdir(parents=True)
  started=dict(pid=os.getpid(),identity=sup.process_identity(os.getpid()),runtime_argv=sys.orig_argv,registry=registry_ref,selection=selection_ref,selection_ref_file=pin(wrapper),scope_queue=selection['scope_queue'],scope=entry['scope'],slot=entry['slot'],original_native_owner=str(C.H),candidate_release=pin(H/'RELEASE.json'),factor_usable=False)
  with(attempt/'STARTED.json').open('x')as f:json.dump(started,f,ensure_ascii=False,indent=2)
  try:
   result=run_segments(selection,sup)
   with(attempt/'TERMINAL.json').open('x')as f:json.dump(result,f,ensure_ascii=False,indent=2)
  except BaseException as e:
   with(attempt/'FAILED.json').open('x')as f:json.dump(dict(error=repr(e),retry=False,scope=entry['scope']),f,ensure_ascii=False,indent=2)
   raise
if __name__=='__main__':main()
