import ast,json
import run,recover
source=run.phase_source();tree=ast.parse(source);assign=next(n for n in ast.walk(tree)if isinstance(n,ast.Assign)and any(isinstance(t,ast.Name)and t.id=='command'for t in n.targets))
for kind in ['compute','check']:
 ns=dict(HERE=run.H,kind=kind,task=run.TASK);exec(compile(ast.Module(body=[assign],type_ignores=[]),'argv_fixture','exec'),ns);assert ns['command'][-3:]==[str(run.H/'recover.py'),kind,run.TASK]
assert 'cap=1<<30'in source and 'child.wait('in source;assert "['compute','check']"in open(run.__file__).read();assert 'm.compute(OWN)'in open(recover.__file__).read()and 'm.check_stream(OWN,'in open(recover.__file__).read()
print(json.dumps(dict(status='COMPUTE_CHECK_ORIGINAL_NATIVE_ARGV_FIXTURES_PASSED',actual_compute_calls=0,actual_check_calls=0,effects=False)))
