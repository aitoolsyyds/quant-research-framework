"""Original supervised phase, combined parent/child1GiB and same shared annual256MiB."""
from pathlib import Path
import json,sys,ast,importlib.util
import container as C
H=Path(__file__).resolve().parent;G=H.parent
def load(path,name):
 s=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m

def main():
 for ref in json.loads((H/'RELEASE.json').read_text())['pins']:C.checked(ref)
 sys.path.insert(0,str(G/'technical_recursive77_recovery_queue_v3'));import api
 p,_=api.scope(api.H/'scopes/block_244');snapshot=api.budget(p)
 source=G/'fiscal_partial_recovery/supervise.py';m=load(source,'_metadata_container_original_supervisor');m.HERE=H
 text=ast.get_source_segment(source.read_text(),next(n for n in ast.parse(source.read_text()).body if isinstance(n,ast.FunctionDef)and n.name=='phase'))
 changes=[("cap=(3 if kind=='compute' else 2)*(1<<30)",'cap=1<<30'),('rss=group_rss().get(child.pid,0)','rss=group_rss().get(child.pid,0)+CURRENT_SUPERVISOR_RSS()'),('if rss>cap or time.monotonic()-start>7200 or log.tell()>16*(1<<20):','if rss>cap or OUTPUT_BYTES()>256<<20 or time.monotonic()-start>7200 or log.tell()>16*(1<<20):')]
 for old,new in changes:assert text.count(old)==1;text=text.replace(old,new)
 observe=load(G/'technical_27_2024_memory_candidate_v1/observe.py','_metadata_container_original_observe');m.CURRENT_SUPERVISOR_RSS=observe.current_rss;m.OUTPUT_BYTES=lambda:api.A.stat_budget(snapshot)+sum(x.stat().st_size for x in H.rglob('*')if x.is_file()and'__pycache__'not in x.parts)
 assert m.OUTPUT_BYTES()<=256<<20,'UNCHANGED_SHARED_YEAR256_PRECHECK'
 exec(compile(text,str(source)+':metadata_only_original_total1GiB_shared256','exec'),vars(m));m.phase('pilot_metadata','pack');result=json.loads((H/'RESULT.json').read_text());launch=json.loads((H/'native/pilot_metadata/pack.launch.json').read_text());exit=json.loads((H/'native/pilot_metadata/pack.exit.json').read_text());assert exit['native_exit']==0 and exit['source']=='OWN_SUBPROCESS_WAIT'and exit['pid']==launch['pid']==result['pid']and exit['identity']==launch['identity'];assert result['keys']==428 and not result['whole_year_capacity_proved']
 with(H/'TERMINAL.json').open('x')as f:json.dump(dict(status='NATIVE0_METADATA_ONLY_LOSSLESS_COLD428_WAIT_ROOT_NOT_YEAR_FIT',launch=C.pin(H/'native/pilot_metadata/pack.launch.json'),exit=C.pin(H/'native/pilot_metadata/pack.exit.json'),result=C.pin(H/'RESULT.json'),shared_budget_bytes=m.OUTPUT_BYTES(),formal_credit=0),f,indent=2)
if __name__=='__main__':main()
