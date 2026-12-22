"""Exact parameter-only private functions from accepted finite8 entry; no numerical clone."""
from pathlib import Path
from types import ModuleType
import ast,copy,hashlib,importlib.util,json,sys
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent;ORIGINAL=GOAL/'technical_finite_first8_preparation_v1/recover.py'
def doc(p):return json.loads(Path(p).read_bytes())
def pin(p):
 b=Path(p).read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def checked(ref):assert pin(ref['path'])==ref,'PIN_DRIFT';return Path(ref['path'])
def save(p,x):
 with Path(p).open('x')as f:json.dump(x,f,ensure_ascii=False,indent=2);f.write('\n')
 return pin(p)
def original():
 sp=importlib.util.spec_from_file_location('_accepted_finite8_original',ORIGINAL);m=importlib.util.module_from_spec(sp);sp.loader.exec_module(m);return m

def bound(scope):
 scope=Path(scope);item=doc(scope/'PLAN.json');master=doc(HERE/'PLAN.json');expected=next(g for g in master['groups']if g['id']==item['id']);assert item['sources']==expected['sources']and item['sample_keys']==expected['sample_keys']and item['components']==expected['components']
 old=original();ns=dict(vars(old),HERE=scope,FROZEN_SOURCES=item['sources'],NUMERIC_SAMPLES=len(item['sample_keys']),FROZEN_SAMPLE_KEYS=item['sample_keys'],COMMON_PREPARE_EXIT=HERE/'native/finite.queue.prepare/prepare.exit.json')
 tree=ast.parse(ORIGINAL.read_text());changes=[]
 for name in ['context','prepare','compute']:
  fn=copy.deepcopy(next(n for n in tree.body if isinstance(n,ast.FunctionDef)and n.name==name))
  if name=='context':
   sites=[n for n in ast.walk(fn)if isinstance(n,ast.Assert)and ast.unparse(n.test)=="shared[:8] == plan['sources'] and (not set(plan['sources']).intersection(rec))"];assert len(sites)==1
   sites[0].test=ast.parse("plan['sources']==FROZEN_SOURCES and 1<=len(FROZEN_SOURCES)<=8 and len(FROZEN_SOURCES)==len(set(FROZEN_SOURCES)) and set(FROZEN_SOURCES)<=set(allids) and not set(FROZEN_SOURCES).intersection(rec)",mode='eval').body;changes.append('exact_frozen_group_in_original_registry')
  if name=='prepare':
   sites=[n for n in ast.walk(fn)if isinstance(n,ast.Assert)and ast.unparse(n.test)=="len(cases) == 1 and cases[0]['key'][2] == 'TALIB::SMA'"];assert len(sites)==1
   sites[0].test=ast.parse("len(cases)==NUMERIC_SAMPLES and sorted(x['key']for x in cases)==FROZEN_SAMPLE_KEYS",mode='eval').body;changes.append('exact_existing_gold_projection')
  if name=='compute':
   class Adapt(ast.NodeTransformer):
    def visit_BinOp(self,n):
     if ast.unparse(n)=="HERE / 'native/finite8.109467.20240102/prepare.exit.json'":changes.append('actual_shared_prepare_exit');return ast.Name('COMMON_PREPARE_EXIT',ast.Load())
     return self.generic_visit(n)
    def visit_Assert(self,n):
     if ast.unparse(n.test)=='found == set(gold) and len(found) == 1':n.test=ast.parse('found==set(gold) and len(found)==NUMERIC_SAMPLES',mode='eval').body;changes.append('honest_numeric_count')
     return self.generic_visit(n)
    def visit_keyword(self,n):
     if n.arg=='original_numeric_samples':n.value=ast.Name('NUMERIC_SAMPLES',ast.Load());changes.append('reported_numeric_projection')
     if n.arg=='other7_sources_not_independently_arithmetic_recomputed':n.arg='all_keys_independent_arithmetic';n.value=ast.Constant(False)
     return self.generic_visit(n)
   fn=Adapt().visit(fn)
  # Status strings only describe the new partial-group entry, never oldfirst8 or full day.
  for n in ast.walk(fn):
   if isinstance(n,ast.Constant)and isinstance(n.value,str):
    if n.value=='FIRST8_ORIGINAL_API_SUBSET_PREPARE0_NO_FACTOR':n.value='FINITE_GROUP_ORIGINAL_API_PARAMETERS_PREPARED_NO_FACTOR'
    if n.value=='FINITE_FIRST8_NATIVE_API_EXACT_GROUP_AND_ORIGINAL1_SMA_SAMPLE0_PARTIAL_ONLY':n.value='FINITE_PARTIAL_GROUP_NATIVE_API_GRID_AND_PROJECTED_GOLD_PASSED'
  ast.fix_missing_locations(fn);exec(compile(ast.Module(body=[fn],type_ignores=[]),str(ORIGINAL)+':frozen_partial_group_parameters_only','exec'),ns)
 assert sorted(changes)==sorted(['exact_frozen_group_in_original_registry','exact_existing_gold_projection','actual_shared_prepare_exit','honest_numeric_count','reported_numeric_projection']),changes
 return ns

def phase_evidence(scope,item):
 p=Path(scope);task=item['task'];exit=doc(p/'native'/task/'compute.exit.json');launch=doc(p/'native'/task/'compute.launch.json');result=doc(p/'GROUP_RESULT.json')
 assert exit['source']=='OWN_SUBPROCESS_WAIT'and exit['native_exit']==0 and exit['reason']is None and exit['pid']==launch['pid']==result['pid']and exit['identity']==launch['identity']
 assert launch['argv']==['/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python','-B','-u',str(p/'recover.py'),'compute',task]and launch['rss_cap']==1<<30
 assert result['sources']==item['sources']and result['day']=='2024-01-02'and result['keys']==item['components']and result['original_numeric_samples']==len(item['sample_keys'])and result['full265_complete']is False
 checked(result['group_wire']);events=[json.loads(x)for x in(p/'SOURCE_EVENTS.jsonl').read_text().splitlines()];assert [x['source_id']for x in events if x['stage']=='source_enter']==item['sources']and [x['source_id']for x in events if x['stage']=='source_return']==item['sources']and all(x['stage']!='source_error'for x in events)
 return dict(item=item,launch=pin(p/'native'/task/'compute.launch.json'),exit=pin(p/'native'/task/'compute.exit.json'),result=pin(p/'GROUP_RESULT.json'),wire=result['group_wire'],states=result['states'])

def main(scope):
 scope=Path(scope);item=doc(scope/'PLAN.json');assert len(sys.argv)==3 and sys.argv[1]=='compute'and sys.argv[2]==item['task'],'EXACT_GROUP_ONLY'
 assert not(scope/'GROUP_RESULT.json').exists(),'NO_RECOMPUTE';ns=bound(scope);result=ns['compute']();assert result['keys']==item['components'];save(scope/'GROUP_RESULT.json',result);print(json.dumps(result,ensure_ascii=False))
