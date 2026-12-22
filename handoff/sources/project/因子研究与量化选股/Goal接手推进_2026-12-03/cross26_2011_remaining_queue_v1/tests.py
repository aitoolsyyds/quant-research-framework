"""No factory/bind/oracle/producer/check execution: phase boundary behavior only."""
import ast,json,tempfile
from pathlib import Path
import controller as q
rows=q.jobs();assert len(rows)==63 and sum(x['keys']for x in rows)==15642042 and all(x['bucket']!=0 for x in rows)
source=q.phase_source();tree=ast.parse(source);assign=next(n for n in ast.walk(tree)if isinstance(n,ast.Assign)and any(isinstance(t,ast.Name)and t.id=='command'for t in n.targets))
for kind in q.PHASES:
 task=rows[0]['scope'];ns=dict(QUEUE_ARGV=q.argv,task=task,kind=kind);exec(compile(ast.Module(body=[assign],type_ignores=[]),'argv_fixture','exec'),ns);argv=ns['command'];assert argv==q.argv(task,kind)
 if kind=='expected':assert argv[-1]==str(Path(rows[0]['owner'])/'build_expected.py')and len(argv)==4
 else:assert argv[-3:]==[str(q.H/'recover.py'),kind,task]
assert 'cap=1<<30'in source and 'child.wait('in source
with tempfile.TemporaryDirectory()as t:
 d=Path(t);assert q.receipt_state(d,'compute')=='FRESH';(d/'compute.launch.json').write_text('{}');assert q.receipt_state(d,'compute')=='INTERRUPTED_NO_AUTO_RETRY';(d/'compute.exit.json').write_text('{}');assert q.receipt_state(d,'compute')=='VALIDATE_NATIVE_RESULT'
 good=dict(pid=44,identity=[44,'start'],native_exit=0,source='OWN_SUBPROCESS_WAIT',reason=None,peak_sampled_rss=10);launch=dict(pid=44,identity=[44,'start'],rss_cap=1<<30,argv=['original']);(d/'compute.launch.json').write_text(json.dumps(launch));(d/'compute.exit.json').write_text(json.dumps(good));q.native(d,'compute',['original'])
 for delta in [dict(native_exit=-15),dict(identity=[44,'reuse']),dict(reason='RESOURCE_OR_TIME_LIMIT'),dict(peak_sampled_rss=(1<<30)+1)]:
  (d/'compute.exit.json').write_text(json.dumps(good|delta))
  try:q.native(d,'compute',['original'])
  except ValueError:pass
  else:raise AssertionError('NATIVE_FAILURE_OR_PID_DRIFT_MUST_REJECT')
 p=d/'artifact';p.write_text('original');ref=q.pin(p);q.checked(ref);p.write_text('drift')
 try:q.checked(ref)
 except ValueError:pass
 else:raise AssertionError('NO_HASH_ONLY_SKIP_WITHOUT_READBACK')
try:q.gate()
except ValueError as e:assert str(e)=='WAIT_ROOT_BUCKET00_FULLCHECK_ADOPTION'
else:raise AssertionError('NO_PRODUCTION_WITHOUT_REAL_FIRST_CHECK_AND_ROOT')
print(json.dumps(dict(status='63_SCOPE_SINGLELANE_NATIVE_ARGV_INTERRUPTION_FAILURE_HASH_AND_GATE_FIXTURES_PASSED',scopes=63,keys=15642042,prepare_calls=0,oracle_calls=0,producer_calls=0,effects=False)))
