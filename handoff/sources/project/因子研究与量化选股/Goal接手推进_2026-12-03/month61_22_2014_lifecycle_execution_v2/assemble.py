"""Compile exact old entry with only checkpoint/runtime guards and GC hook."""
import ast
from recovery_common import H,OLD,ID,doc,checked,need

def assemble():
 ref=doc(H/'RELEASE.json')['old_entry'];source=checked(ref).read_text();replacements={
 'HOME = Path(__file__).resolve().parent':f'HOME = Path({str(OLD)!r})',
 'f"{phase}-001"':'f"{phase}-002"',
 'os.environ["PIPELINE_TASK_IDENTITY"] == node["identity"]':'os.environ["PIPELINE_TASK_IDENTITY"] == RECOVERY_NODE["identity"]',
 'os.environ["PIPELINE_ATTEMPT"] == "1"':'os.environ["PIPELINE_ATTEMPT"] == "2"',
 'os.environ["PIPELINE_RUN_MODE"] == "fresh"':'os.environ["PIPELINE_RUN_MODE"] == "checkpoint"',
 'command = node["task"]["command" if phase == "compute" else "check_command"]':'command = RECOVERY_NODE["task"]["command" if phase == "compute" else "check_command"]',
 'mode="fresh", index=1,':'mode="checkpoint", index=2,',
 'settled_compute=1':'settled_compute=2',
 'loaded = annual.binding(scope, adoption, policy, inventory, row)':'loaded = annual.binding(scope, adoption, policy, inventory, row)\nLIFECYCLE_EVENTS = []\nLIFECYCLE_BINDING = lifecycle.install(loaded[0], LIFECYCLE_EVENTS) if phase == "compute" else None',
 }
 for old,new in replacements.items():need(source.count(old)==1,'EXACT_ENTRY_REPLACEMENT:'+old);source=source.replace(old,new)
 source+='\nif phase == "compute":\n    loaded[0].save(out/"producer_attempts/002/LIFECYCLE_BOUNDARY_EVENTS.json", dict(runtime_identity=RECOVERY_NODE["identity"], logical_identity=node["identity"], patch=LIFECYCLE_BINDING, events=LIFECYCLE_EVENTS, math_changed=False))\n'
 compile(source,str(H/'entry.py')+':OLD_ENTRY_CHECKPOINT2_LIFECYCLE','exec');return source
