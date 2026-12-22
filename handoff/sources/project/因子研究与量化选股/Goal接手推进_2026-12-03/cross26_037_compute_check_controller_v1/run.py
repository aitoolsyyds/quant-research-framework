"""Same-process original compute→verified terminal→original check. No numerical wrapper process."""
from pathlib import Path
from hashlib import sha256
import fcntl,importlib.util,json,os,sys
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent;CANDIDATE=GOAL/'cross26_037_production_cache_candidate_v1'

def pin(p):
 p=Path(p);b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=sha256(b).hexdigest())
def checked(r):assert pin(r['path'])==r,'PIN_DRIFT';return Path(r['path'])
def doc(p):return json.loads(Path(p).read_bytes())
def save(p,x):
 with Path(p).open('x')as f:json.dump(x,f,ensure_ascii=False,indent=2);f.write('\n')
 return pin(p)
def preflight():
 for r in doc(HERE/'PLAN.json')['pins']+doc(HERE/'RELEASE.json')['pins']:checked(r)
 return doc(CANDIDATE/'PLAN.json')
def processes():
 sys.path.insert(0,str(GOAL.parent/'本地自动流水线_2026-12-03/scheduler_v2'));from processes import process_identity,group_rss
 return process_identity,group_rss

def native(kind,p,identity=None,groups=None):
 if identity is None:identity,groups=processes()
 root=CANDIDATE/'native'/p['task'];e=doc(root/(kind+'.exit.json'));l=doc(root/(kind+'.launch.json'));argv=[str(GOAL.parent.parent/'.venv-qlib/bin/python'),'-B','-u',str(CANDIDATE/'recover.py'),kind,p['task']]
 assert e['source']=='OWN_SUBPROCESS_WAIT'and e['native_exit']==0 and e['reason']is None,'NOT_REAL_NATIVE0'
 assert e['pid']==l['pid']and e['identity']==l['identity']and len(e['identity'])==2,'PID_START_IDENTITY'
 assert l['argv']==argv and l['rss_cap']==1<<30,'EXACT_ORIGINAL_NATIVE_ARGV_CAP'
 assert identity(e['pid'])is None and e['identity'][0]not in groups(),'NATIVE_PROCESS_GROUP_NOT_GONE'
 return e,l

def verify_compute(p):
 e,l=native('compute',p);m=doc(CANDIDATE/'COMPUTE_METHOD.json');r=doc(checked(m['ready']));assert e['pid']==m['pid']==r['native_pid'],'COMPUTE_DRIVER0_NOT_PRODUCTION0'
 assert r['request']==p['request']and r['offsets']==p['offsets']and r['keys']==p['expected_keys']and r['sources']==26,'EXACT_SEGMENT_READY_SCOPE'
 assert m['private_code_release']==pin(CANDIDATE/'CODE_RELEASE.json')and m['source_hook_proof']==pin(CANDIDATE/'AST_PROOF.json')and m['seed_provenance']==p['seed_adoption'],'RUNTIME_SOURCE_SEED_CLOSURE'
 assert m['other25_original_path']is True and m['full_year_pass']is False and m['formal_credit']==0 and m['combined_bytes']<256<<20
 for ref in r['files']+m['private_cache']+[m['cache_events'],m['private_code_release'],m['source_hook_proof']]+m['seed_provenance']:checked(ref)
 events=[json.loads(line)for line in checked(m['cache_events']).read_text().splitlines()];seed=[x for x in events if x['period']=='2011-01-03'];assert len(seed)==2 and {x['label']for x in seed}=={'037_first_history_only','037_second_current_only'}
 for x in seed:
  assert x['kind']=='COLD_FULL_MISS_REPLAY'and x['readonly_seed']is True and x['original_miss_seconds']==0 and x['cache']in p['seed_pins'],'ADOPTED_SEED_WAS_RECOMPUTED'
 for x in events:
  c=x['consumer'];assert c['pid']==e['pid']and c['identity']==e['identity']and c['argv']==l['argv'][3:]and c['runtime_argv'][-3:]==l['argv'][-3:]and c['program']==pin(CANDIDATE/'recover.py')and c['code_release']==m['private_code_release']and c['request']==p['request']and c['task']==p['task'],'ACTUAL_NODE_CONSUMER_IDENTITY'
 for ref in p['seed_pins']:checked(ref)
 return dict(native_exit=pin(CANDIDATE/'native'/p['task']/'compute.exit.json'),native_launch=pin(CANDIDATE/'native'/p['task']/'compute.launch.json'),compute_method=pin(CANDIDATE/'COMPUTE_METHOD.json'),segment_ready=m['ready'],seed_replays=len(seed),native_pid=e['pid'],process_group_gone=True)

def verify_check(p):
 e,l=native('check',p);m=doc(CANDIDATE/'CHECK_METHOD.json');r=doc(checked(m['partial_check']));assert m['pid']==e['pid']and m['compute_exit']==pin(CANDIDATE/'native'/p['task']/'compute.exit.json')and m['compute_launch']==pin(CANDIDATE/'native'/p['task']/'compute.launch.json')and m['compute_method']==pin(CANDIDATE/'COMPUTE_METHOD.json')
 assert m['private_code_release']==pin(CANDIDATE/'CODE_RELEASE.json')and m['offsets']==p['offsets']and m['keys']==r['full_keys']==p['expected_keys']and m['independent_samples']==r['independent_samples']==len(p['sample_keys'])and r['differences']==0
 assert r['complete']is False and m['not_original_v6_program_receipt']is True and m['full_year_pass']is False and m['formal_credit']==0,'PARTIAL_ONLY_NOT_ORIGINAL_V6_OR_FORMAL'
 return dict(native_exit=pin(CANDIDATE/'native'/p['task']/'check.exit.json'),native_launch=pin(CANDIDATE/'native'/p['task']/'check.launch.json'),check_method=pin(CANDIDATE/'CHECK_METHOD.json'),partial_check=m['partial_check'],native_pid=e['pid'],process_group_gone=True)

def sequence(stage,compute_gate,check_gate):
 stage('compute');compute=compute_gate();stage('check');check=check_gate();return compute,check

def main():
 assert len(sys.argv)==2 and sys.argv[1]in['preflight','run'];mode=sys.argv[1];p=preflight()
 if mode=='preflight':
  for kind in ['compute','check']:assert not(CANDIDATE/'native'/p['task']/(kind+'.launch.json')).exists(),'NOT_FRESH_NO_RETRY'
  print('CONTROLLER_FROZEN_PINS_FRESH_ONLY_NO_COMPUTE_OR_CHECK');return
 with (HERE/'controller.lock').open('a')as f:
  fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB);assert not(HERE/'LAUNCH.json').exists(),'NO_CONTROLLER_RETRY'
  identity,_=processes();save(HERE/'LAUNCH.json',dict(pid=os.getpid(),identity=list(identity(os.getpid())),argv=list(sys.argv),runtime_argv=list(sys.orig_argv),release=pin(HERE/'RELEASE.json'),task=p['task'],topology='ONE_CONTROLLER_CALLS_ORIGINAL_PHASE_IN_PROCESS_ONE_NATIVE_CHILD_PER_PHASE'))
  sys.path.insert(0,str(CANDIDATE));s=importlib.util.spec_from_file_location('_frozen037_original_phase_driver',CANDIDATE/'run.py');runner=importlib.util.module_from_spec(s);s.loader.exec_module(runner)
  def stage(kind):
   # Direct function call: no extra subprocess/driver between this owner and original native phase.
   argv=list(sys.argv)
   try:sys.argv=[str(CANDIDATE/'run.py'),kind];runner.main()
   finally:sys.argv=argv
  try:
   compute,check=sequence(stage,lambda:verify_compute(p),lambda:verify_check(p));save(HERE/'WAIT_ROOT.json',dict(status='WAIT_ROOT',compute=compute,check=check,candidate_ready=pin(CANDIDATE/'READY.json'),controller_release=pin(HERE/'RELEASE.json'),full_year_pass=False,formal_posted=False,original_v6_program_receipt=False))
  except BaseException as exc:
   save(HERE/'FAILED.json',dict(status='FAILED_NO_CHECK_WITHOUT_ACCEPTED_COMPUTE',error=repr(exc),check_launch_exists=(CANDIDATE/'native'/p['task']/'check.launch.json').exists(),formal_posted=False));raise
if __name__=='__main__':main()
