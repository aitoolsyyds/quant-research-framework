from pathlib import Path
import json,sys,ast,importlib.util
H=Path(__file__).resolve().parent;G=H.parent;V=G/'technical_recursive77_metadata_container_v1';sys.path.insert(0,str(V));import container as C

def load(path,name):
 s=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m

def main():
 for ref in json.loads((H/'RELEASE.json').read_text())['pins']:C.checked(ref)
 sys.path.insert(0,str(G/'technical_recursive77_recovery_queue_v3'));import api;p,_=api.scope(api.H/'scopes/block_244');snap=api.budget(p);source=G/'fiscal_partial_recovery/supervise.py';m=load(source,'_fresh_cold_original_phase');m.HERE=H;text=ast.get_source_segment(source.read_text(),next(n for n in ast.parse(source.read_text()).body if isinstance(n,ast.FunctionDef)and n.name=='phase'))
 for old,new in [("cap=(3 if kind=='compute' else 2)*(1<<30)",'cap=1<<30'),('rss=group_rss().get(child.pid,0)','rss=group_rss().get(child.pid,0)+CURRENT_SUPERVISOR_RSS()'),('if rss>cap or time.monotonic()-start>7200 or log.tell()>16*(1<<20):','if rss>cap or OUTPUT_BYTES()>256<<20 or time.monotonic()-start>7200 or log.tell()>16*(1<<20):')]:assert text.count(old)==1;text=text.replace(old,new)
 obs=load(G/'technical_27_2024_memory_candidate_v1/observe.py','_fresh_cold_observe');m.CURRENT_SUPERVISOR_RSS=obs.current_rss;layout=G/'technical_recursive77_block_layout_v1';m.OUTPUT_BYTES=lambda:api.A.stat_budget(snap)+sum(p.stat().st_size for root in[H,layout]for p in root.rglob('*')if p.is_file()and'__pycache__'not in p.parts);assert m.OUTPUT_BYTES()<=256<<20;exec(compile(text,str(source)+':fresh_cold_total1GiB_same_year256','exec'),vars(m))
 for kind in['source','restore']:m.phase('two_fragment_cold',kind)
 e=json.loads((H/'native/two_fragment_cold/restore.exit.json').read_text());assert e['native_exit']==0
 with(H/'TERMINAL.json').open('x')as f:json.dump(dict(status='NATIVE_SOURCE0_THEN_FRESH_RESTORE0_WAIT_ROOT',source_exit=C.pin(H/'native/two_fragment_cold/source.exit.json'),restore_exit=C.pin(H/'native/two_fragment_cold/restore.exit.json'),result=C.pin(H/'RESULT.json'),original_year_bytes=api.A.stat_budget(snap),combined_guard_bytes=m.OUTPUT_BYTES(),year_cap=256<<20,formula_calls=0,formal_credit=0),f,indent=2)
if __name__=='__main__':main()
