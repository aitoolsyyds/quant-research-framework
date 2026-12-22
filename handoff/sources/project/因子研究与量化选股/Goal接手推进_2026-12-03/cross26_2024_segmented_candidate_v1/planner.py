"""Metadata-only three-site native provenance adaptation of original scope planner."""
from pathlib import Path
from types import SimpleNamespace
import ast,json,sys
import binding as B
H,G,OWN=B.H,B.G,B.OWN

def plan(target):
 r,b=B.input_gate();sample=B.doc(B.pin(OWN/'PRESPECIFIED_SAMPLES.json'));gold=B.doc(B.pin(OWN/'GOLD_READY.json'));B.need(sample['sample_count']==gold['sample_count']==len(gold['values']),'ACTUAL_GOLD_AXIS')
 raw=Path(B.C.__file__).read_text();fn=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef)and n.name=='segment_plans');edits=[]
 class Native(ast.NodeTransformer):
  def visit_Call(self,n):
   self.generic_visit(n)
   if isinstance(n.func,ast.Name)and n.func.id=='dict':
    names={k.arg for k in n.keywords}
    if 'year_input_reuse'in names:
     n.keywords=[k for k in n.keywords if k.arg!='year_input_reuse'];n.keywords.append(ast.keyword(arg='input_source_binding',value=ast.Name(id='SOURCE_BINDING',ctx=ast.Load())));edits.append('native_closure' if 'declared_shared_files'in names else 'native_queue')
     if 'full_output_endpoints'in names:n.keywords.extend([ast.keyword(arg='input_provenance_kind',value=ast.Constant('ORIGINAL_NATIVE_NS2_YEAR_INPUT')),ast.keyword(arg='same_year_hardlink_reuse',value=ast.Constant(False))])
   return n
 fn=Native().visit(fn);B.need(edits==['native_closure','native_queue'],'EXACT_NATIVE_PROVENANCE_METADATA_SITES');ast.fix_missing_locations(fn)
 # Historical source map remains code evidence only. Current adopted NS2 closure is explicit.
 ns=vars(B.C)|dict(H=H,V=H,original=SimpleNamespace(job=B.job,entry=lambda:SimpleNamespace(context=lambda own:B.M.sources()[0].context(own))),verify_release=B.verify_release,SOURCE_BINDING=B.pin(H/'INPUT_SOURCE_BINDING.json'))
 exec(compile(ast.Module(body=[fn],type_ignores=[]),str(B.C.__file__)+':native2024','exec'),ns);return ns['segment_plans'](B.SCOPE,Path(target))
if __name__=='__main__':B.need(len(sys.argv)==2,'METADATA_TARGET_ONLY');print(json.dumps(plan(sys.argv[1]),ensure_ascii=False))
