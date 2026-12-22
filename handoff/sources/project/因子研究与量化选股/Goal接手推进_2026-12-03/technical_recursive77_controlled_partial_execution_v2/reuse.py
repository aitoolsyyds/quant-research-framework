"""Original source_reuse: only honest controlled-partial lineage metadata changes."""
from pathlib import Path
import ast,importlib.util
H=Path(__file__).resolve().parent;G=H.parent
S=G/'technical_recursive77_recovery_queue_v3/source_reuse.py'
s=importlib.util.spec_from_file_location('_exact_original_source_reuse_for_controlled_partial',S);O=importlib.util.module_from_spec(s);s.loader.exec_module(O)
lookup=O.lookup

def functions():
 raw=S.read_text();changes=[("original_failed_native_exit=-15 if count else None","original_controlled_partial_native_exit=0 if count else None"),("lineage='FAILED_NATIVE_CANONICAL_ARTIFACT_INDEPENDENTLY_INSPECTED',original_compute_exit=inspection['old_compute_exit']","lineage='CONTROLLED_PARTIAL_NATIVE0_INDEPENDENTLY_INSPECTED_NOT_FULL_COMPUTE0',partial_compute_exit=inspection['partial_compute_exit']")]
 text=raw
 for a,b in changes:assert text.count(a)==1;text=text.replace(a,b)
 back=text
 for a,b in reversed(changes):assert back.count(b)==1;back=back.replace(b,a)
 assert ast.dump(ast.parse(back),include_attributes=False)==ast.dump(ast.parse(raw),include_attributes=False)
 ns=dict(vars(O));exec(compile(text,str(S)+':controlled_lineage_metadata_only','exec'),ns);return ns

def controlled(inspection):
 assert inspection['status']=='INDEPENDENT_CONTROLLED_PARTIAL69_NATIVE0_94_NOT_FULL107'and inspection['partial_native_exit']==0 and inspection['producer_success']is False and 'old_compute_exit'not in inspection and inspection['keys']==94 and inspection['sources']==69
 return functions()
def bind(original_adapter,original_run,sink,observe,inspection):return controlled(inspection)['bind'](original_adapter,original_run,sink,observe,inspection)
def sink_class(original,inspection):return controlled(inspection)['sink_class'](original,inspection)
