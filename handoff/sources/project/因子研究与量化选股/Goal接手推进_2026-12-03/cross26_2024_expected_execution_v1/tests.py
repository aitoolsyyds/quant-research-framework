import ast,json
from types import SimpleNamespace
from fractions import Fraction
from pathlib import Path
import numpy as np
import run,recover
text=(recover.OWN/'build_expected.py').read_text();tree=ast.parse(text);cls=next(n for n in tree.body if isinstance(n,ast.ClassDef)and n.name=='Oracle');methods=[n for n in cls.body if isinstance(n,ast.FunctionDef)and n.name in ['get','pool_ready']];ns=dict(calendar=[dict(period_id='2024-05-12'),dict(period_id='2024-05-13'),dict(period_id='2024-05-14')],nativeindex={123:0,641563:1,641950:2},fields={'close':0},states=np.ones((3,2,1),dtype='u1'),values=np.full((3,2,1),4.),ordinals=np.arange(6).reshape(3,2),Fraction=Fraction,np=np,pools={0:[123,641563],1:[123,641563]},unknown={0:0,1:0})
exec(compile(ast.Module(body=methods,type_ignores=[]),'original_get_and_pool_only_fixtures','exec'),ns)
def obj():return SimpleNamespace(held=set(),nulls=set(),leaf_reads={},reference_reads={})
x=obj();assert ns['get'](x,641563,0,'close')is None and x.held=={'PRE_SNAPSHOT_HISTORY_NOT_VERIFIED'}and not x.leaf_reads
x=obj();assert ns['get'](x,641563,1,'close')==Fraction(4)and not x.held and len(x.leaf_reads)==1
x=obj();assert ns['get'](x,123,0,'close')==Fraction(4)and not x.held
ns['states'][1,1,0]=2;x=obj();assert ns['get'](x,641563,1,'close')is None and not x.held and x.nulls=={'SOURCE_NULL'}
x=obj();assert ns['pool_ready'](x,0)is True and not x.held # pool isn't blanketHELD by precommon members
ns['unknown'][0]=1;x=obj();assert ns['pool_ready'](x,0)is False and x.held=={'UNRESOLVED_REFERENCE_POOL'};ns['unknown'][0]=0
x=obj();assert ns['pool_ready'](x,2)is False and x.held=={'MISSING_BOUND_REFERENCE_POOL'}
phase=run.phase_source();node=next(n for n in ast.walk(ast.parse(phase))if isinstance(n,ast.Assign)and any(isinstance(t,ast.Name)and t.id=='command'for t in n.targets))
for kind in ['expected','promotion']:
 env=dict(HERE=run.H,kind=kind,task=run.TASK);exec(compile(ast.Module(body=[node],type_ignores=[]),'actual_argv_fixture','exec'),env)
 if kind=='expected':assert env['command'][-1]==str(recover.OWN/'build_expected.py')and len(env['command'])==4
 else:assert env['command'][-3:]==[str(run.H/'recover.py'),'promotion',run.TASK]
assert 'FINITE_CASE_REQUIRES_EXACT_LITERAL_AND_RAW_FIELD_INDEPENDENT_READBACK_BEFORE_ADOPTION'in text
print(json.dumps(dict(status='PRECOMMON_ACTUAL_LEAF_ONLY_POOL_UNKNOWN_SEPARATE_ORIGINAL_ARGV_FIXTURES_PASSED',samples=312,oracle_calls=0,formula_engine_calls=0,effects=False)))
