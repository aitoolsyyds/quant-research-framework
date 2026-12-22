from pathlib import Path
import json,sys,fcntl,os,time
import binding as B
H=B.H

def selection(s):
 q=B.doc(s['scope_queue']);B.need(s['candidate_release']==B.pin(H/'RELEASE.json')and s['scope']==q['scope']==B.SCOPE and s['scope_queue']==B.pin(H/'plans/QUEUE.json'),'EXACT_ROOT2024_QUEUE_RELEASE');B.need(q['validated_prefix_groups']==[]and q['original_failed_prefix_reused']is False and q['input_provenance_kind']=='ORIGINAL_NATIVE_NS2_YEAR_INPUT' and q['input_source_binding']==B.pin(H/'INPUT_SOURCE_BINDING.json'),'NATIVE_NS2_INPUT_NO_FAKE_PREFIX');B.job(q['scope']);return q
if __name__=='__main__':
 B.need(len(sys.argv)==2,'EXACT_ROOT_SELECTION_REF');B.verify_release();ref=json.loads(Path(sys.argv[1]).read_text());s=B.doc(ref);selection(s)
 with(H/'scope.lock').open('a')as lock:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB);sup=B.supervisor_factory(B.G/'fiscal_partial_recovery/supervise.py')
  for k in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS','ARROW_NUM_THREADS']:os.environ[k]='2'
  target=H/'attempts'/str(time.time_ns());target.mkdir(parents=True);B.C.save(target/'STARTED.json',dict(pid=os.getpid(),identity=sup.process_identity(os.getpid()),selection=ref,runtime_argv=sys.orig_argv))
  try:r=B.run_segments(s,sup);B.C.save(target/'TERMINAL.json',r)
  except BaseException as e:B.C.save(target/'FAILED.json',dict(error=repr(e),retry=False));raise
