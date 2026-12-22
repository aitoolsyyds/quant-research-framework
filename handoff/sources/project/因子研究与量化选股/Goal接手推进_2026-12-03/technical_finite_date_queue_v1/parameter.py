"""Private date-only binding of accepted subset, evidence and compact aggregation."""
from pathlib import Path
import ast,importlib.util,sys
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent;OLD=GOAL/'technical_finite_remaining_queue_v1'
sys.path.append(str(OLD))
def load(p,name):
 s=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m
def api_for(dayroot):
 m=load(OLD/'api.py','_date_queue_accepted_api');m.HERE=Path(dayroot);m.GOAL=GOAL;m.EXPECTED_DAY=m.doc(Path(dayroot)/'PLAN.json')['day']
 text=(OLD/'api.py').read_text();node=next(n for n in ast.parse(text).body if isinstance(n,ast.FunctionDef)and n.name=='phase_evidence');hits=[n for n in ast.walk(node)if isinstance(n,ast.Constant)and n.value=='2024-01-02'];assert len(hits)==1
 class Date(ast.NodeTransformer):
  def visit_Constant(self,n):return ast.Name('EXPECTED_DAY',ast.Load())if n.value=='2024-01-02'else n
 node=Date().visit(node);ast.fix_missing_locations(node);exec(compile(ast.Module(body=[node],type_ignores=[]),str(OLD/'api.py')+':date_parameter_only','exec'),vars(m));return m
def aggregate(dayroot):
 a=api_for(dayroot);ns=dict(Path=Path,Counter=__import__('collections').Counter,sha256=__import__('hashlib').sha256,sys=sys,os=__import__('os'),json=__import__('json'),api=a,HERE=Path(dayroot),GOAL=GOAL)
 text=(OLD/'recover.py').read_text();fn=next(n for n in ast.parse(text).body if isinstance(n,ast.FunctionDef)and n.name=='aggregate');code=ast.get_source_segment(text,fn)
 edits={"plan=api.doc(HERE/'PLAN.json');adopted=api.doc(api.checked(plan['adopted_first8']));wires=[adopted['group_wire']];records=[]":"plan=api.doc(HERE/'PLAN.json');wires=[];records=[]", "plan['groups'][1:]":"plan['groups']", "scope='FINITE188_COMPONENT209_ONLY_20240102_NOT_FULL265'":"scope='FINITE188_COMPONENT209_ONLY_'+plan['day']+'_NOT_FULL265'", "reused_first8=plan['adopted_first8']":"adopted_prior_results_not_recomputed=plan['adopted_prior_results']", 'original_numeric_samples=1':'original_numeric_samples=sum(len(g[\'sample_keys\'])for g in plan[\'groups\'])'}
 for old,new in edits.items():assert code.count(old)==1,(old,code.count(old));code=code.replace(old,new)
 exec(compile(code,str(OLD/'recover.py')+':date_only_all25_groups','exec'),ns);return ns['aggregate']()
