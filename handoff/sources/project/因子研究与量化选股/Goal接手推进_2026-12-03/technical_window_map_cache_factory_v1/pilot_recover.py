from pathlib import Path
import json,sys,os,importlib.util,ast
H=Path(__file__).resolve().parent;G=H.parent;GEN=G/'technical_generic_scope_execution_v2';QUEUE=G/'technical_generic_execution_queue_v1'
def load(path,name):
 s=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m
def main():
 p=json.loads((H/'PILOT_PLAN.json').read_bytes());kind,task=sys.argv[1:];native=p['native'];assert int(task.split('_')[0])==native and kind in ['compute','check','collect'];own=Path(p['scope']['write_path']);sys.path.insert(0,str(GEN));import generic as g;g.release();g.verify_binding(own)
 if kind=='compute':
  from pilot_adapter import bind_adapter
  adapter=bind_adapter(g.bound('adapter',own));result=adapter.compute(native);out=own/'segments';out.mkdir(exist_ok=True);g.save(out/(task+'.json'),dict(pid=os.getpid(),native=native,result=result,effects=False));return
 if kind=='check':print(json.dumps(g.bound('adapter',own).check(native,allow_empty=False)));return
 # Original evidence reader, one exact private-argv bridge only. Never claim legacyargv unchanged.
 sys.path.insert(0,str(QUEUE));e=load(QUEUE/'evidence.py','_pilot_original_queue_evidence');context=e.verify_expected(p['scope']);reader=e.native_reader(p['scope']['bucket']);phase=e.original.phase;source=Path(e.SOURCE).read_text();node=next(n for n in ast.parse(source).body if isinstance(n,ast.FunctionDef)and n.name=='phase');code=ast.get_source_segment(source,node);old="Path(launch['argv'][-3])==root/'recover.py'";assert code.count(old)==1;code=code.replace(old,'Path(launch["argv"][-3])==PRIVATE_PILOT_RECOVER');ns=phase.__globals__|dict(PRIVATE_PILOT_RECOVER=H/'pilot_recover.py');exec(compile(code,str(e.SOURCE)+':exact_private_pilot_argv_bridge','exec'),ns)
 from types import FunctionType
 bound=FunctionType(reader.__code__,reader.__globals__|dict(phase=ns['phase']),reader.__name__,reader.__defaults__,reader.__closure__);own,scope,target,pre,expected,wanted,input_sha,_=context;record=bound(own,target,scope,expected,wanted,input_sha,native,own);g.save(H/'PILOT_VERIFIED.json',dict(status='PRIVATE_FACTORY_PILOT_FULLGRID_AND_ORIGINAL_SAMPLES_CHECKED_WAIT_ROOT',native=native,record=record,scope=p['scope'],private_argv_bridge_declared=True,legacy_queue_adoption_required=True,formal_increment=0,effects=False));print(json.dumps(dict(native=native,keys=record['keys'],samples=record['samples'],formal_increment=0,effects=False)))
if __name__=='__main__':main()
