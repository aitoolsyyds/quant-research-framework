"""Only parameterized runtime guards, attempt/mode and proven GC hook."""
import ast
from gc_common import *
def assemble(scope):
 node,_=job(scope);a=node['attempt'];mode=node['mode'];ref=doc(H/'RELEASE.json')['old_entry'];source=checked(ref).read_text();replacements={
 'HOME = Path(__file__).resolve().parent':f'HOME = Path({str(OLD)!r})',
 'f"{phase}-001"':f'f"{{phase}}-{a:03d}"',
 'os.environ["PIPELINE_TASK_IDENTITY"] == node["identity"]':'os.environ["PIPELINE_TASK_IDENTITY"] == RUNTIME_NODE["identity"]',
 'os.environ["PIPELINE_ATTEMPT"] == "1"':f'os.environ["PIPELINE_ATTEMPT"] == "{a}"',
 'os.environ["PIPELINE_RUN_MODE"] == "fresh"':f'os.environ["PIPELINE_RUN_MODE"] == "{mode}"',
 'command = node["task"]["command" if phase == "compute" else "check_command"]':'command = RUNTIME_NODE["task"]["command" if phase == "compute" else "check_command"]',
 'mode="fresh", index=1,':f'mode="{mode}", index={a},',
 'settled_compute=1':f'settled_compute={a}',
 'loaded = annual.binding(scope, adoption, policy, inventory, row)':'loaded = annual.binding(scope, adoption, policy, inventory, row)\nLIFECYCLE_EVENTS = []\nLIFECYCLE_BINDING = lifecycle.install(loaded[0], LIFECYCLE_EVENTS) if phase == "compute" else None',
 }
 for old,new in replacements.items():need(source.count(old)==1,'EXACT_SOURCE_ASSEMBLY:'+old);source=source.replace(old,new)
 source+=f'\nif phase == "compute":\n    loaded[0].save(out/"producer_attempts/{a:03d}/LIFECYCLE_BOUNDARY_EVENTS.json", dict(runtime_identity=RUNTIME_NODE["identity"], logical_identity=node["identity"], patch=LIFECYCLE_BINDING, events=LIFECYCLE_EVENTS, math_changed=False))\n'
 compile(source,str(H/'entry.py')+':explicit_runtime_logical_gc','exec');return source
