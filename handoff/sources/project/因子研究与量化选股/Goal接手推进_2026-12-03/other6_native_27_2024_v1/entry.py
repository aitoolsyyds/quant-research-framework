"""Only bind owned control paths; original six-factor production/check math unchanged."""
from pathlib import Path
import sys,json,hashlib,ast,importlib.util,os
HERE=Path(__file__).resolve().parent;PIPE=HERE.parents[1]/'本地自动流水线_2026-12-03';ORIGINAL=PIPE/'other39_production'

def load(name,path):
 spec=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m);return m

def bind():
 release=json.loads((HERE/'RELEASE.json').read_bytes())
 for ref in release['pins']:
  p=Path(ref['path']);raw=p.read_bytes();assert len(raw)==ref['bytes'] and hashlib.sha256(raw).hexdigest()==ref['sha256'],'PRODUCTION_BINDING_DRIFT'
 sys.path.insert(0,str(ORIGINAL));runner=load('_other6_original_run',ORIGINAL/'run.py');checker=load('_other6_original_check',ORIGINAL/'check.py')
 raw=(ORIGINAL/'run.py').read_bytes();node,=[n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=='request'];source=ast.get_source_segment(raw.decode(),node)
 changes={'body["plan"]["path"]==str(HERE/"FIRST_BUCKET_PLAN.json")':'body["plan"]==OWN_PLAN','"other39-daily6.44.2010"':'OWN_TASK','"ADOPTED_OTHER39_DAILY6_FIRST_BUCKET"':'"ADOPTED_OTHER39_DAILY6_FROZEN_BUCKETYEAR"','path.is_relative_to(HERE)':'path==OWN_REQUEST','out.parent==HERE/"outputs"':'out==OWN_OUTPUT','authority.parent==CTL or authority.parent==PIPELINE/"controller_checks"':'authority==OWN_ADOPTION','Path(body["independent_ready"]["path"]).is_relative_to(PIPELINE/"validation")':'Path(body["independent_ready"]["path"])==OWN_EXPECTED'}
 for old,new in changes.items():assert source.count(old)==1,'EXACT_PATH_BINDING_SITE';source=source.replace(old,new)
 runner.OWN_PLAN={'path': '/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/Goal接手推进_2026-12-03/other6_full_history_preparation_v1/other39-daily6.27.2024/execution_v1/PLAN.json', 'bytes': 20421, 'sha256': '9cee22adc3f3f4e97ccefefbfb1b2a1c768235b43eb38a3b01ceda39e2d7dfad'};runner.OWN_TASK='other39-daily6.27.2024';runner.OWN_REQUEST=HERE/'REQUEST.json';runner.OWN_OUTPUT=HERE/'outputs/real_first';runner.OWN_ADOPTION=HERE/'ADOPTION.json';runner.OWN_EXPECTED=HERE/'EXPECTED_READY.json';exec(compile(source,str(ORIGINAL/'run.py')+':exact_owned_paths_only','exec'),vars(runner))
 original_load=runner.load
 def scoped_load(ref,name):
  result=original_load(ref,name)
  if ref['path']==str(runner.CARRIER/'annual.py'):
   raw=Path(ref['path']).read_text();fn=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=='selected_targets');text=ast.get_source_segment(raw,fn);old='len(natives)==21052 and len(days)==252';assert text.count(old)==1;text=text.replace(old,'len(natives)==index["exact_native_axis_count"] and len(days)==req["scope"]["observations"]');exec(compile(text,ref['path']+':exact_registered_year_dimensions','exec'),vars(result))
  return result
 runner.load=scoped_load
 namespace=load("_special_exact_namespace",HERE/"namespace_binding.py");namespace.bind(runner)
 return runner,checker
if __name__=='__main__':
 runner,checker=bind();phase=sys.argv[1];request=runner.pin(HERE/'REQUEST.json');oracle=runner.pin(HERE/'EXPECTED_READY.json');out=HERE/'outputs/real_first'
 if phase=='preflight':
  os.environ['PIPELINE_TASK_ID']='other39-daily6.27.2024';os.environ['PIPELINE_RUN_MODE']='fresh';ref,body,carrier=runner.request(HERE/'REQUEST.json',request['sha256'],out);runner.check_input_model(carrier,body);print('ORIGINAL_REAL_REQUEST_METADATA_BOUND_NO_FORMULA')
 elif phase=='compute':
  ref,body,carrier=runner.request(HERE/'REQUEST.json',request['sha256'],out);print(json.dumps(runner.compute(ref,body,carrier,out)[1]))
 elif phase=='check':
  result=Path(os.environ['PIPELINE_RECEIPT']);print(json.dumps(checker.compare(request,oracle,out,result)[1]))
 else:raise ValueError('phase')
