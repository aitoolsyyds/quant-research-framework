"""Reproduce two review findings against frozen scheduler v1, isolated synthetic data."""
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
import sys,json,subprocess,time,datetime
HERE=Path(__file__).resolve().parent;ROOT=HERE.parent
sys.path[:0]=[str(ROOT/'validation'),str(ROOT/'scheduler')]
from acceptance import Case,wait_for
import pipeline,state
out=[]
with TemporaryDirectory(dir=HERE,prefix='pause_race_') as directory:
 c=Case(Path(directory).resolve());c.add('base');c.save();r=c.call('run');assert r.returncode==0
 root,_,plan,_=pipeline.load_plan(c.root/'config.json',c.root/'policy.json')
 original=pipeline.output_identity
 with state.connect(c.state) as db:
  seen=[]
  def pause_during_readback(*a,**kw):
   value=original(*a,**kw);state.set_pause(db,True);seen.append(state.is_paused(db));return value
  with patch.object(pipeline,'output_identity',side_effect=pause_during_readback):
   pipeline.initial_state(db,plan,c.state,resume=True)
  lost=bool(seen) and not state.is_paused(db)
  out.append({'finding':'resume_loses_new_pause_during_initial_recheck','reproduced':lost,'pause_observed_during_recheck':seen,'pause_after_resume_initialization':state.is_paused(db)})
with TemporaryDirectory(dir=HERE,prefix='pause_attempt_') as directory:
 c=Case(Path(directory).resolve());target,task=c.add('single_budget',mode='resumable',resume='checkpoint');task['max_attempts']=1;c.save()
 runner=subprocess.Popen(c.argv('run'),stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
 try:
  wait_for((target/'PART.json').is_file);p=c.call('pause');stdout,stderr=runner.communicate(timeout=8);assert p.returncode==0
  prior=c.rows()['single_budget'];r=c.call('resume');after=c.rows()['single_budget']
  out.append({'finding':'operator_pause_exhausts_max_attempts_one','reproduced':after['state']=='blocked' and after['reason']=='COMPUTE_ATTEMPT_CAP','before':{k:prior[k] for k in ['state','compute_attempts']},'after':{k:after[k] for k in ['state','compute_attempts','reason']},'resume_exit':r.returncode})
 finally:
  if runner.poll() is None:
   c.call('pause');runner.communicate(timeout=8)
record={'at':datetime.datetime.now(datetime.timezone.utc).isoformat(),'scope':'frozen v1 isolated fixtures; real scheduler child for attempt budget, instrumented actual initialization for pause race','findings':out,'production_calls':0,'efficacy':False}
with (HERE/'pause_edge_reproductions_v1.json').open('x') as f:f.write(json.dumps(record,ensure_ascii=False,indent=2)+'\n')
print(json.dumps(record,ensure_ascii=False))
