import ast,json
from pathlib import Path
from types import SimpleNamespace,FunctionType
import run,recover
# No native launch, quote reads or formula execution.
a,m=recover.sources();r,b=a.context(recover.OWN);calendar=json.loads(Path(r['input']['calendar']['path']).read_bytes())['calendar']
class Original:
 def for_dates(self,cal):return lambda p,t,f:('ORIGINAL_PROVIDER',p,t,f)
module=SimpleNamespace(Market=Original);other=SimpleNamespace(Market=Original);loader=recover.production_loader(lambda p,n:module if Path(p)==a.SOURCE/'run.py'else other,a,r,calendar);bound=loader(a.SOURCE/'run.py','fixture');assert bound.Market is not Original;assert loader(a.SOURCE/'check.py','fixture')is other and other.Market is Original
market=bound.Market();leaf=market.for_dates(calendar);di={c['period_id']:i for i,c in enumerate(calendar)};assert leaf('SHARADAR:641563',di['2024-05-10'],'close')[1]=='PRE_SNAPSHOT_HISTORY_NOT_VERIFIED';assert leaf('SHARADAR:641563',di['2024-05-13'],'close')[0]=='ORIGINAL_PROVIDER';assert leaf('SHARADAR:123',0,'close')[0]=='ORIGINAL_PROVIDER'
for fn in [m.compute,m.check_stream]:
 wrapped=FunctionType(fn.__code__,vars(m)|dict(context=a.context),fn.__name__,fn.__defaults__,fn.__closure__);assert wrapped.__code__ is fn.__code__ # Exact original code object; no math executed.
source=run.phase_source();node=next(n for n in ast.walk(ast.parse(source))if isinstance(n,ast.Assign)and any(isinstance(t,ast.Name)and t.id=='command'for t in n.targets))
for kind in ['compute','check']:
 ns=dict(HERE=run.H,kind=kind,task=run.TASK);exec(compile(ast.Module(body=[node],type_ignores=[]),'original_argv_fixture','exec'),ns);assert ns['command'][-3:]==[str(run.H/'recover.py'),kind,run.TASK]
assert 'cap=1<<30'in source and 'child.wait('in source
print(json.dumps(dict(status='EXACT_ORIGINAL_COMPUTE_CHECK_CODEOBJ_AND_NS2_MARKET_ROLE_NATIVEARGV_FIXTURES_PASSED',prepare_calls=0,oracle_calls=0,producer_calls=0,effects=False)))
