from shared import *
import domains_full as D
plan=verify();need(len(plan['buckets'])==64 and sum(r['keys']for r in plan['buckets'])==489677 and sum(r['new_keys']for r in plan['buckets'])==489665,'EXACT_SCOPE');need(sum(len(r['reused_keys'])for r in plan['buckets'])==12,'EXCLUDE12_NO_REGATE')
names=[]
for r in plan['buckets']:
 need(sum(r['batch_counts'])==r['new_keys']and all(0<n<=1000 for n in r['batch_counts']),'BOUNDED_PARTITIONS');names.append(task(r['bucket']))
 for i in range(len(r['batch_counts'])):names.append(task(r['bucket'],i))
need(len(set(names))==len(names),'DISJOINT_NATIVE_TASKS')
# Dynamic count-domain law, deliberately unlike bucket0 sizes.
d=dict(physical_prefix_rows=99,physical_extension_rows=3,projected_prefix_rows=7,projected_extension_rows=3,native_ids=[27,641563],native_summary={27:dict(prefix_rows=7,extension_rows=1),641563:dict(prefix_rows=0,extension_rows=2)})
D.validate('prefix',99,{27:7},d);D.validate('monthly_extension',3,{27:1,641563:2},d)
try:D.validate('prefix',7,{27:7},d)
except ValueError:pass
else:raise AssertionError('PHYSICAL_PROJECTED_MIX_NOT_REJECTED')
print('PASS full64 scope/exact12 exclusion/dynamic physical projection counters, max1000 and unique tasks')
# Independent canonical metadata cases, including absence and missing upper.
from metadata import expected_canonical
for lower,first,current,state in [(23,'2020-01-01',True,'SOURCE_NULL'),(24,'2020-01-01',True,'PENDING_REFERENCE'),(1,None,True,'HELD'),(23,'2020-01-01',False,'HELD')]:
 month='2021-11'if lower==23 else'2021-12';signal='2022-01-03T21:00:01+00:00';fact=dict(native=7,month=month,signal_available_at=signal,latest_input_available_at=signal,own_qualification=dict(state=1,known_at=signal),input_bundle=dict(sha256='ARTIFICIAL_SNAPSHOT'));admit=dict(lower=lower,current_observed=current);origin=dict(first_project_source_date=first,namespaces=[1],source_pins=[])
 bu=dict(fact=fact,origin=origin,source_fact={},scope={});expected=dict(admitted_prefix=admit,state_candidate=state);scope=dict(clocks={month:signal},source_inputs={})
 old_classify=interface.gate.classify;interface.gate.classify=lambda *a,**k:(_ for _ in()).throw(AssertionError('EXPECTED_MUST_NOT_CLASSIFY'))
 try:out=expected_canonical(bu,expected,scope)
 finally:interface.gate.classify=old_classify
 need(out['state_candidate']==state and out['project_version']==PV and out['context_version']==CV and out['input_context_version']=='MOMVOL_PROJECT_OBS_MONTH_BOUND_V2','INDEPENDENT_CANONICAL_VERSION_STATE')
# Exercise actual queue step in isolated temp files, never a native process.
import run as Q
import tempfile
from types import SimpleNamespace
with tempfile.TemporaryDirectory()as td:
 root=Path(td);Q.H=root;Q.verify=lambda:None;target=root/'artifact.json';Q.artifact=lambda *a:target;Q.proof=lambda *a:pin(target)
 def native_mock(*a):
  ep=root/'native'/task(0,0)/'check.exit.json';need(doc(ep)['native_exit']==0,'ARTIFICIAL_EXIT');return dict(exit=pin(ep))
 Q.native=native_mock;calls=[]
 def phase(name,kind):
  calls.append(name);f=root/'native'/name;f.mkdir(parents=True);target.write_text('{}');(f/(kind+'.exit.json')).write_text('{"native_exit":0}')
 m=SimpleNamespace(phase=phase)
 Q.step(m,0,0,'check',{});need(len(calls)==1,'RUN_ONCE');need(Q.step(m,0,0,'check',{})=='REUSED'and len(calls)==1,'VERIFIED_REPLAY_NO_COMPUTE');target.write_text('{"changed":true}')
 try:Q.step(m,0,0,'check',{})
 except ValueError:pass
 else:raise AssertionError('VERIFIED_DRIFT_ACCEPTED')
print('PASS independent canonical scope/clock/bound metadata and actual queue once/replay/drift test')

# Call the exact frozen standalone oracle on artificial scalar facts while both
# production decision entrypoints are disabled; no real source rows/gate run.
original_oracle=load('_momvol_independent_scalar_oracle_test',V/'oracle.py')
classify,countgate=interface.gate.classify,interface.gate.COUNT_GATE
interface.gate.classify=lambda *a,**k:(_ for _ in()).throw(AssertionError('NO_CLASSIFY'))
interface.gate.COUNT_GATE=lambda *a,**k:(_ for _ in()).throw(AssertionError('NO_COUNT_GATE'))
try:
 for lower,first,month,want in [(23,'2020-01-01','2021-11','SOURCE_NULL'),(24,'2020-01-01','2021-12','PENDING_REFERENCE'),(23,None,'2021-11','HELD')]:
  result=original_oracle.expected(lower,first,month,current_observed=True,prefix_verified=True,known_at='2022-01-03T21:00:01+00:00',cutoff='2022-01-03T21:00:01+00:00',upper_coverage_verified=True)
  need(result==want,'EXACT_STANDALONE_ORACLE_INDEPENDENCE')
finally:interface.gate.classify,interface.gate.COUNT_GATE=classify,countgate
print('PASS frozen integer oracle independent with production entrypoints disabled')
