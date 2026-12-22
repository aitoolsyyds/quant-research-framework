import ast,json
import run,recover
s=run.phase_source();tree=ast.parse(s);assign=next(n for n in ast.walk(tree)if isinstance(n,ast.Assign)and any(isinstance(t,ast.Name)and t.id=='command'for t in n.targets));assert isinstance(assign.value,ast.IfExp)
for kind in ['expected','promotion']:
 ns=dict(HERE=run.H,kind=kind,task=run.TASK);exec(compile(ast.Module(body=[assign],type_ignores=[]),'fixture','exec'),ns);argv=ns['command'];assert argv[:3]==['/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python','-B','-u']
 if kind=='expected':assert argv[-1]==str(recover.OWN/'build_expected.py')and len(argv)==4
 else:assert argv[-3:]==[str(run.H/'recover.py'),'promotion',run.TASK]
assert 'cap=1<<30'in s and 'child.wait('in s;assert "['expected','promotion']"in open(run.__file__).read();assert 'FINITE_CASE_REQUIRES_EXACT_LITERAL_AND_RAW_FIELD_INDEPENDENT_READBACK_BEFORE_ADOPTION'in (recover.OWN/'build_expected.py').read_text()
print(json.dumps(dict(status='ORIGINAL_EXPECTED_ARGV_AND_PROMOTION_BINDING_FIXTURES_PASSED',oracle_calls=0,prepare_calls=0,production_calls=0,effects=False)))
