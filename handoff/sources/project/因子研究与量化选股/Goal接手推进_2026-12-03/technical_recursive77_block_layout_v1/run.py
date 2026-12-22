from pathlib import Path
import sys,json,ast,importlib.util
H=Path(__file__).resolve().parent;G=H.parent;sys.path.insert(0,str(G/'technical_recursive77_metadata_container_v1'));import container as C

def load(path,name):
 s=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m

def main():
 for ref in json.loads((H/'RELEASE.json').read_text())['pins']:C.checked(ref)
 sys.path.insert(0,str(G/'technical_recursive77_recovery_queue_v3'));import api;p,_=api.scope(api.H/'scopes/block_244');snapshot=api.budget(p);source=G/'fiscal_partial_recovery/supervise.py';m=load(source,'_two_block_original_phase');m.HERE=H
 text=ast.get_source_segment(source.read_text(),next(n for n in ast.parse(source.read_text()).body if isinstance(n,ast.FunctionDef)and n.name=='phase'))
 edits=[("cap=(3 if kind=='compute' else 2)*(1<<30)",'cap=1<<30'),('rss=group_rss().get(child.pid,0)','rss=group_rss().get(child.pid,0)+CURRENT_SUPERVISOR_RSS()'),('if rss>cap or time.monotonic()-start>7200 or log.tell()>16*(1<<20):','if rss>cap or OUTPUT_BYTES()>256<<20 or time.monotonic()-start>7200 or log.tell()>16*(1<<20):')]
 for old,new in edits:assert text.count(old)==1;text=text.replace(old,new)
 observe=load(G/'technical_27_2024_memory_candidate_v1/observe.py','_two_block_observe');m.CURRENT_SUPERVISOR_RSS=observe.current_rss;m.OUTPUT_BYTES=lambda:api.A.stat_budget(snapshot)+sum(x.stat().st_size for x in H.rglob('*')if x.is_file()and'__pycache__'not in x.parts)
 assert m.OUTPUT_BYTES()<=256<<20;exec(compile(text,str(source)+':two_block_total1GiB_original_year256','exec'),vars(m));m.phase('two_recursive_fragments','pack');root=H/'native/two_recursive_fragments';l=json.loads((root/'pack.launch.json').read_text());e=json.loads((root/'pack.exit.json').read_text());r=json.loads((H/'RESULT.json').read_text());assert e['source']=='OWN_SUBPROCESS_WAIT'and e['native_exit']==0 and e['pid']==l['pid']==r['pid']and e['identity']==l['identity']and r['keys']==749
 with(H/'TERMINAL.json').open('x')as f:json.dump(dict(status='TWO_RECURSIVE_FRAGMENTS_LOSSLESS_STORAGE_NATIVE0_WAIT_ROOT_NOT_FULL_YEAR',launch=C.pin(root/'pack.launch.json'),exit=C.pin(root/'pack.exit.json'),result=C.pin(H/'RESULT.json'),original_year_guard_bytes=api.A.stat_budget(snapshot),new_layout_total_files_bytes=sum(x.stat().st_size for x in H.rglob('*')if x.is_file()),combined_guarded_bytes=m.OUTPUT_BYTES(),year_cap=256<<20,engineering_witness_excluded_by_ROOT=C.pin(G/'technical_recursive77_metadata_container_v1/ROOT_QA_WITNESS_CLASSIFICATION.json'),no_deletions=True,formula_calls=0,formal_credit=0),f,indent=2)
if __name__=='__main__':main()
