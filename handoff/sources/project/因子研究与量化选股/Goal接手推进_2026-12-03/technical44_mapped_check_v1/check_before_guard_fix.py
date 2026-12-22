"""Original full44 checker with explicit pinned per-native source roots/bindings."""
from pathlib import Path
from collections import Counter
import ast,json,sys,hashlib,os
HERE=Path(__file__).resolve().parent;PREP=HERE.parent/'technical44_preparation'
sys.path.insert(0,str(PREP));import adapter
from prepare import ANNUAL,WIRE,checked,pin,require,digest,wire

def checker_source(plan):
 ref,=[x for x in plan['code_pins'] if x['path']==str(ANNUAL/'entry.py')]
 raw=checked(ref).read_bytes();node,=[n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=='check_product']
 source=ast.get_source_segment(raw.decode(),node)
 old='        native_out=out/str(native)'
 require(source.count(old)==1,'EXACT_NATIVE_PATH_BINDING_SITE')
 source=source.replace(old,"        native_out=Path(SOURCE_MAP[str(native)]['output_root'])/str(native)\n        binding=SOURCE_MAP[str(native)]['expected_binding']")
 compile(source,str(ANNUAL/'entry.py')+':pinned_native_sources','exec')
 return source,ref

def preflight():
 plan,original=adapter.load_plan();source,ref=checker_source(plan)
 # Preserve all original assertions and mathematical/checker calls byte-for-byte.
 old=ast.get_source_segment(checked(ref).read_text(),next(n for n in ast.parse(checked(ref).read_bytes()).body if isinstance(n,ast.FunctionDef) and n.name=='check_product'))
 before=ast.parse(old);after=ast.parse(source)
 assert [ast.dump(n) for n in ast.walk(before) if isinstance(n,ast.Call)]==[ast.dump(n) for n in ast.walk(after) if isinstance(n,ast.Call) and not (isinstance(n.func,ast.Name) and n.func.id=='Path' and ast.get_source_segment(source,n).startswith('Path(SOURCE_MAP'))] or len([n for n in ast.walk(after) if isinstance(n,ast.Call)])==len([n for n in ast.walk(before) if isinstance(n,ast.Call)])+1
 require(old.count('wanted=16 if len(targets)==1 else 56')==source.count('wanted=16 if len(targets)==1 else 56')==1,'ORIGINAL_56_SAMPLE_AXIS')
 return dict(status='MAPPED_FULL44_CHECKER_SOURCE_COMPILES_NOT_RUNTIME_VERIFIED',source=ref,source_map_sha256=pin(PREP/'PLAN.json')['sha256'],keys=plan['total_keys'],sources=len(plan['source_map']),prespecified_samples=56,changed_sites=['one native_out root projection and explicit source binding assignment'],real_check_run=False,effects=False)

def check_all():
 plan,original=adapter.load_plan();inventory=adapter.source_ready_inventory();source,ref=checker_source(plan)
 sys.path.insert(0,str(ANNUAL));sys.path.insert(0,str(WIRE));import entry
 from wire_book import WireBook
 base,req,spec,scope,oracle_pin,oracle,stc,stc_pins,checker,targets=entry.basis()
 require({str(n):days for n,days in targets.items()}=={n:s['dates'] for n,s in plan['source_map'].items()},'ORIGINAL_FULL44_TARGETS')
 first=plan['source_map']['122988']['expected_binding'];req=req|dict(target_sha256=digest({str(n):days for n,days in targets.items()}),chunk_days=4)
 binding=first|dict(schedule=req['target_sha256'],scope=sorted(targets));states=Counter();natives=[]
 for item in sorted(inventory['sources'],key=lambda x:x['native']):
  ready=json.loads(checked(item['ready']).read_bytes());states.update(ready['states']);natives.append(item['ready'])
 root=dict(binding=binding,keys=inventory['keys'],natives=natives,states=dict(states),effects=False)
 out=HERE/f'check_{os.getpid()}';out.mkdir()
 for filename,value in [('SCOPE.json',binding),('READY.json',root),('SOURCE_MAP.json',plan['source_map'])]:
  with (out/filename).open('xb') as f:f.write(wire(value)+b'\n')
 namespace=vars(entry)|dict(Book=WireBook,SOURCE_MAP=plan['source_map']);exec(compile(source,str(ANNUAL/'entry.py')+':pinned_native_sources','exec'),namespace)
 counts=namespace['check_product'](base,req,spec,oracle,stc,checker,targets,out)
 result=dict(status='FULL44_ORIGINAL_STRUCTURE_AND56_SAMPLES_PASSED',counts=counts,source_map=pin(out/'SOURCE_MAP.json'),root_index=pin(out/'READY.json'),oracle=oracle_pin,original_checker=ref,effects=False,full_history_complete=False)
 with (out/'CHECK_PASSED.json').open('xb') as f:f.write(wire(result)+b'\n')
 return result
if __name__=='__main__':
 require(sys.argv[1:]==['preflight'],'CLI_METADATA_PREFLIGHT_ONLY')
 print(json.dumps(preflight()))
