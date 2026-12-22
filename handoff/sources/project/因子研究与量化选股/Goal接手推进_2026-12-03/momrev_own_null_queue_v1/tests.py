"""Artificial exact scope/task mapping and target binding, no real phase."""
from evidence import task,doc,C,H,need
p=doc(C/'PLAN.json');tasks=[];total=0
for r in p['buckets']:
 b=r['bucket'];tasks.append(task(b));assert sum(r['batch_counts'])==r['keys']
 for i,n in enumerate(r['batch_counts']):assert 1<=n<=1000;tasks.append(task(b,i));total+=n
assert len(set(tasks))==len(tasks)and total==489677 and task(0,0)=='momrev.own.null.bucket00.batch00'
# Exercise actual step with an artificial local child-receipt producer.
import run as Q
import tempfile,json
from pathlib import Path
from types import SimpleNamespace
with tempfile.TemporaryDirectory()as td:
 root=Path(td);Q.H=root;Q.verify_release=lambda:None;Q.task=lambda b,i:'ARTIFICIAL';artifact=root/'artifact.json'
 Q.phase_artifact=lambda *args:artifact
 Q.evidence_for=lambda *args:dict(artifact=Q.pin(artifact))
 def native(*args):
  ep=root/'native/ARTIFICIAL/check.exit.json';e=Q.doc(ep);assert e['native_exit']==0;return dict(exit=Q.pin(ep))
 Q.native=native;calls=[]
 def phase(name,kind):
  calls.append((name,kind));f=root/'native'/name;f.mkdir(parents=True,exist_ok=True);artifact.write_text('{}');(f/(kind+'.exit.json')).write_text(json.dumps(dict(native_exit=0)))
 m=SimpleNamespace(phase=phase)
 assert Q.step(m,0,0,'check',{})=='EXECUTED_OR_EXIT0_RECOVERED'and len(calls)==1
 assert Q.step(m,0,0,'check',{})=='VERIFIED_REUSED'and len(calls)==1
 artifact.write_text('{"drift":true}')
 try:Q.step(m,0,0,'check',{})
 except ValueError:pass
 else:raise AssertionError('DRIFT_REPLAY_ACCEPTED')
with tempfile.TemporaryDirectory()as td:
 root=Path(td);Q.H=root;artifact=root/'artifact.json';artifact.write_text('{}');Q.phase_artifact=lambda *args:artifact
 try:Q.step(SimpleNamespace(phase=lambda *args:(_ for _ in()).throw(AssertionError('SHOULD_NOT_RUN'))),0,0,'check',{})
 except RuntimeError:pass
 else:raise AssertionError('UNOWNED_ARTIFACT_RECALCULATED')
print('PASS exact64/task scope, max1000, actual-step once/replay/drift and unowned-artifact refusal')
