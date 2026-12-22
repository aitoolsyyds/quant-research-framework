from pathlib import Path
from types import ModuleType,FunctionType
import importlib.util,sys,ast,json,hashlib,os
H=Path(__file__).resolve().parent;G=H.parent;PREP=G/'other6_CHNR_delta_preparation_v1';PIPE=G.parent/'本地自动流水线_2026-12-03'
def load(path,name):
 s=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m

def bind(dest):
 request=json.loads((dest/'REQUEST.json').read_text());E=load(PREP/'entry.py','_CHNR_exact_delta_metadata_owner');assert E.H==PREP and E.G==G
 raw=(PREP/'delta_adapter.py').read_text();tree=ast.parse(raw);sites=[n for n in tree.body if isinstance(n,ast.Import)and any(a.name=='entry'and a.asname=='E'for a in n.names)];assert len(sites)==1;tree.body.remove(sites[0]);D=ModuleType('_CHNR_exact_delta_factory');D.E=E;exec(compile(tree,str(PREP/'delta_adapter.py')+':explicit_module_binding_only','exec'),vars(D))
 source=G/'other6_native_15_2010_v1/entry.py';template=source.read_text();oldref=repr(json.loads((source.parent/'REQUEST.json').read_text())['plan']);assert template.count(oldref)==1;template=template.replace(oldref,repr(request['plan'])).replace('other39-daily6.15.2010',request['task']).replace('ADOPTED_OTHER39_DAILY6_FROZEN_BUCKETYEAR','ADOPTED_OTHER39_DAILY6_CHNR_DELTA_NATIVEYEAR');t=ast.parse(template);t.body=[n for n in t.body if not(isinstance(n,ast.If)and '__name__'in ast.unparse(n.test))];M=ModuleType('_CHNR_original_owned_paths_entry');M.__file__=str(dest/'entry.py');exec(compile(t,str(source)+':exact_delta_owned_control_paths','exec'),vars(M));M.HERE=dest;M.PIPE=PIPE;M.ORIGINAL=PIPE/'other39_production';runner,checker=M.bind();runner.compute=D.compute(runner.compute,runner);checker.compare=D.compare(checker.compare);return runner,checker

def main():
 dest=Path(sys.argv[1]);kind=sys.argv[2];assert dest.parent==H/'years'and dest.name in {str(y)for y in range(2010,2026)}and kind in ['preflight','compute','check'];r,c=bind(dest);ref=r.pin(dest/'REQUEST.json');out=dest/'outputs/real_first'
 if kind=='preflight':
  os.environ['PIPELINE_TASK_ID']=json.loads((dest/'REQUEST.json').read_text())['task'];os.environ['PIPELINE_RUN_MODE']='fresh';ref,body,p=r.request(dest/'REQUEST.json',ref['sha256'],out);r.check_input_model(p,body);print('EXACT_ORIGINAL_REQUEST_AND_DELTA_METADATA_ONLY');return
 if kind=='compute':ref,body,p=r.request(dest/'REQUEST.json',ref['sha256'],out);r.compute(ref,body,p,out);return
 c.compare(ref,c.pin(dest/'EXPECTED_READY.json'),out,Path(os.environ['PIPELINE_RECEIPT']))
if __name__=='__main__':main()
