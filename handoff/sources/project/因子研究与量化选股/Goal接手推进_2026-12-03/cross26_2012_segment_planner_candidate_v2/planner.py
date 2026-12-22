"""Isolated metadata-only original-native input provenance adaptation; no math or phase execution."""
from pathlib import Path
import ast,importlib.util,json,sys
H=Path(__file__).absolute().parent;G=H.parent;OLD=G/'cross26_2012_expected_segment_plan_candidate_v1';sys.path.insert(0,str(OLD))
s=importlib.util.spec_from_file_location('_frozen2012_expected_and_planner',OLD/'controller.py');A=importlib.util.module_from_spec(s);s.loader.exec_module(A)
pin,checked,doc,need=A.pin,A.checked,A.doc,A.need


def native_input_contract(capsule,qa,binding):
 need('year_input_reuse'not in capsule,'THIS2012_CAPSULE_IS_NATIVE_NOT_HARDLINK_REUSE')
 need(qa['capsule']==binding['capsule'] and qa['prepare_exit']==binding['native']['prepare']['exit'] and capsule['request']==binding['request'],'ACTUAL_ORIGINAL_NATIVE_PREPARE_BINDING')
 return dict(kind='ORIGINAL_NATIVE_YEAR_INPUT',actual_input_binding=pin(OLD/'INPUT_BINDING.json'),same_year_hardlink_reuse=False,new_input_prepare_calls_during_planning=0,new_raw_quote_reads_during_planning=0)


def adapted_function():
 """Three metadata sites + explicit adapter pin insertion; all formula/window/selection code retained."""
 A.verify_release();A.verify_input()
 raw=Path(A.C.__file__).read_text();fn=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef)and n.name=='segment_plans');edits=[]
 class Metadata(ast.NodeTransformer):
  def visit_Constant(self,node):
   if node.value=='cross26_2011_failed_prefix_validation_plan_v3/PLAN.json':edits.append('source_basis');return ast.copy_location(ast.Constant(OLD.name+'/SOURCE_BASIS_PLAN.json'),node)
   return node
  def visit_Call(self,node):
   self.generic_visit(node)
   if isinstance(node.func,ast.Name)and node.func.id=='dict':
    names={k.arg for k in node.keywords}
    if 'declared_shared_files'in names and 'year_input_reuse'in names:
     node.keywords=[k for k in node.keywords if k.arg!='year_input_reuse'];node.keywords.append(ast.keyword(arg='input_source_binding',value=ast.Name(id='INPUT_SOURCE_BINDING',ctx=ast.Load())));edits.append('native_closure')
    elif 'full_output_endpoints'in names and 'year_input_reuse'in names:
     node.keywords=[k for k in node.keywords if k.arg!='year_input_reuse'];node.keywords.extend([ast.keyword(arg='input_source_binding',value=ast.Name(id='INPUT_SOURCE_BINDING',ctx=ast.Load())),ast.keyword(arg='input_provenance_kind',value=ast.Constant('ORIGINAL_NATIVE_YEAR_INPUT')),ast.keyword(arg='same_year_hardlink_reuse',value=ast.Constant(False))]);edits.append('native_queue')
   return node
 fn=Metadata().visit(fn);need(edits==['native_closure','source_basis','native_queue'],'EXACT_THREE_METADATA_BOUNDARY_SITES')
 # Add own adapter/input-binding pins to the existing source map before plan generation, not a new source framework.
 index=next(i for i,n in enumerate(fn.body)if isinstance(n,ast.Assign)and any(isinstance(t,ast.Subscript)and isinstance(t.value,ast.Name)and t.value.id=='sources'for t in n.targets))
 fn.body[index+1:index+1]=ast.parse("sources[INPUT_SOURCE_BINDING['path']]=INPUT_SOURCE_BINDING\nsources[PLANNER_RELEASE['path']]=PLANNER_RELEASE").body
 ast.fix_missing_locations(fn);facade=A.SimpleNamespace(job=A.job,entry=A.C.original.entry);ns=vars(A.C)|dict(H=OLD,original=facade,verify_release=A.verify_release,INPUT_SOURCE_BINDING=pin(H/'INPUT_SOURCE_BINDING.json'),PLANNER_RELEASE=pin(H/'RELEASE.json'))
 exec(compile(ast.Module(body=[fn],type_ignores=[]),str(A.C.__file__)+':2012_native_input_metadata_only','exec'),ns);return ns['segment_plans'],edits


def plan(target):
 for ref in doc(pin(H/'RELEASE.json'))['pins']:checked(ref)
 evidence=doc(pin(H/'INPUT_SOURCE_BINDING.json'));binding=doc(pin(OLD/'INPUT_BINDING.json'));qa=doc(binding['input_qa']);capsule=doc(binding['capsule'])
 need(evidence['provenance']==native_input_contract(capsule,qa,binding),'NATIVE_PROVENANCE_NOT_FAKE_REUSE')
 root=doc(pin(OLD/'ROOT_EXPECTED_PROMOTION_ACCEPTANCE.json'));need(root['status']=='ROOT_ORIGINAL2012_INDEPENDENT_EXPECTED_PROMOTION_ADOPTED_NOT_FACTOR'and root['prepared']==pin(OLD/'prepared'/f'{A.SCOPE}.json')and root['gold']==pin(A.OWN/'GOLD_READY.json'),'EXISTING_EXPECTED_NOT_RERUN')
 fn,_=adapted_function();return fn(A.SCOPE,Path(target))
if __name__=='__main__':
 need(len(sys.argv)==2,'FRESH_ABSOLUTE_PLAN_TARGET_ONLY_NO_FACTOR');print(json.dumps(plan(sys.argv[1]),ensure_ascii=False))
