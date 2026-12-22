from pathlib import Path
import sys,json,ast,importlib.util
H=Path(__file__).resolve().parent;G=H.parent;V=G/'technical_recursive77_metadata_container_v1';sys.path.insert(0,str(V));import container as C

def load(path,name):
 s=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m

def main():
 for ref in json.loads((H/'RELEASE.json').read_text())['pins']:C.checked(ref)
 sys.path.insert(0,str(G/'technical_recursive77_recovery_queue_v3'));import api;p,_=api.scope(api.H/'scopes/block_244');snapshot=api.budget(p)
 source=G/'fiscal_partial_recovery/supervise.py';m=load(source,'_lockstep_original_phase');m.HERE=H;text=ast.get_source_segment(source.read_text(),next(n for n in ast.parse(source.read_text()).body if isinstance(n,ast.FunctionDef)and n.name=='phase'))
 changes=[("cap=(3 if kind=='compute' else 2)*(1<<30)",'cap=1<<30'),('rss=group_rss().get(child.pid,0)','rss=group_rss().get(child.pid,0)+CURRENT_SUPERVISOR_RSS()'),('if rss>cap or time.monotonic()-start>7200 or log.tell()>16*(1<<20):','if rss>cap or OUTPUT_BYTES()>256<<20 or time.monotonic()-start>7200 or log.tell()>16*(1<<20):')]
 for old,new in changes:assert text.count(old)==1;text=text.replace(old,new)
 observe=load(G/'technical_27_2024_memory_candidate_v1/observe.py','_lockstep_original_observe');m.CURRENT_SUPERVISOR_RSS=observe.current_rss;proposed=(V/'metadata.tar.gz').stat().st_size+(V/'PLAN.json').stat().st_size
 m.OUTPUT_BYTES=lambda:api.A.stat_budget(snapshot)+proposed+sum(x.stat().st_size for x in H.rglob('*')if x.is_file()and'__pycache__'not in x.parts)
 before=m.OUTPUT_BYTES();assert before<=256<<20;exec(compile(text,str(source)+':lockstep_total1GiB_unchanged_year256','exec'),vars(m));m.phase('pilot_metadata','pack');e=json.loads((H/'native/pilot_metadata/pack.exit.json').read_text());l=json.loads((H/'native/pilot_metadata/pack.launch.json').read_text());result=json.loads((H/'RESULT.json').read_text());assert e['native_exit']==0 and e['pid']==l['pid']==result['pid']and e['identity']==l['identity']
 with(H/'TERMINAL.json').open('x')as f:json.dump(dict(status='REAL_NATIVE0_LOCKSTEP428_METADATA_ONLY_WAIT_ROOT_NO_YEAR_FIT',launch=C.pin(H/'native/pilot_metadata/pack.launch.json'),exit=C.pin(H/'native/pilot_metadata/pack.exit.json'),result=C.pin(H/'RESULT.json'),original_year_guard_bytes=api.A.stat_budget(snapshot),new_proposed_metadata_bytes=proposed,diagnostic_copy_bytes=53003993,diagnostic_copy_classification=C.pin(H/'ENGINEERING_QA_ARTIFACT.json'),required_disk_materialization_bytes=0,maximum_in_memory_group_bytes=result['max_group_canonical_in_memory_bytes'],all_original_year_roots_retained=True,year_guard_cap=256<<20,combined_production_and_proposed_bytes=m.OUTPUT_BYTES(),formal_credit=0),f,indent=2)
if __name__=='__main__':main()
