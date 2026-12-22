"""Explicit pair provenance into unchanged original cold numerical body; no producer entry."""
from pathlib import Path
from types import FunctionType
import importlib.util,sys,ast,inspect,textwrap,hashlib,json,copy
H=Path(__file__).resolve().parent;G=H.parent

def load(p,n):
 s=importlib.util.spec_from_file_location(n,p);m=importlib.util.module_from_spec(s);sys.modules[n]=m;s.loader.exec_module(m);return m
P=load(G/'technical_recursive77_two_endpoint_candidate_v1/pair.py','_typed_pair_source');V=load(G/'technical_recursive77_two_endpoint_candidate_v1/provenance.py','_typed_pair_proof');B=P.B
T=load(B.H/'time_budget.py','_pair_original_time');S=load(B.H/'storage.py','_pair_original_storage')

def validate_pair(plan,launch,exit,result,day,argv,time_binding,alive):
 T.validate(launch,exit,argv,time_binding)
 assert alive(exit['pid'])!=tuple(exit['identity']),'PAIR_PRODUCER_MUST_BE_GONE'
 assert result['days']and len(result['days'])==2 and len({r['day']for r in result['days']})==2
 return V.endpoint_source(plan,launch,exit,result,day,argv)

def cold_function(api,gate):
 """Only admission/made-day/source_compute change; original encode/Reader/math untouched."""
 tree=ast.parse(textwrap.dedent(inspect.getsource(S.store)));fn=tree.body[0]
 cut=next(i for i,n in enumerate(fn.body)if isinstance(n,ast.Assign)and any(isinstance(t,ast.Name)and t.id=='chain'for t in n.targets))
 removed=fn.body[:cut]
 fn.body[:cut]=ast.parse('made, phase, typed_source = pair_cold_gate(scope,p)').body
 class Replace(ast.NodeTransformer):
  def visit_Call(self,node):
   node=self.generic_visit(node)
   if isinstance(node.func,ast.Name)and node.func.id=='dict':
    for k in node.keywords:
     if k.arg=='source_compute':k.value=ast.Name(id='typed_source',ctx=ast.Load())
   return node
 fn=Replace().visit(fn);ast.fix_missing_locations(fn)
 ns=S.store.__globals__|dict(api=api,pair_cold_gate=gate)
 exec(compile(ast.Module(body=[fn],type_ignores=[]),str(H/'bridge.py')+':original_cold_body', 'exec'),ns)
 return ns['store'],dict(original_program=B.pin(Path(S.__file__)),removed_admission_ast_sha256=hashlib.sha256(ast.dump(ast.Module(body=removed,type_ignores=[])).encode()).hexdigest(),new_source='EXPLICIT_TRUE_PAIR_NATIVE_ENDPOINT_SUBSET',numerical_encode_reader_sample_body_unchanged=True)

def cold_gate(plan,launch_ref,exit_ref,result_ref,day,argv,time_binding,alive,checked=B.checked,doc=B.doc):
 launch,exit,result=[doc(checked(r))for r in [launch_ref,exit_ref,result_ref]]
 typed=validate_pair(plan,launch,exit,result,day,argv,time_binding,alive)
 typed.update(launch=launch_ref,exit=exit_ref,pair_numerical_result=result_ref)
 selected=[r for r in result['days']if r['day']==day]
 made=result|dict(days=selected) # keys remains214; NEVER synthetic107 producer result.
 return made,Path(launch_ref['path']).parent,typed

def charges(records,block,original_remaining):
 """Actual phase pin deduplicates pair compute once; duplicate adoption is idempotent."""
 seen={};used={'compute':0.0,'storage':0.0}
 for r in records:
  assert r['block']==block and r['stage']in['compute','storage','merge']
  T.validate(r['launch'],r['exit'],r['argv'],r['time_binding'],require_zero=False)
  key=(r['exit_pin']['path'],r['exit_pin']['sha256']);payload=json.dumps(r,sort_keys=True)
  if key in seen:assert seen[key]==payload,'CONFLICTING_SAME_NATIVE_CHARGE';continue
  seen[key]=payload;lane='compute'if r['stage']=='compute'else'storage';used[lane]+=r['exit']['seconds']
 for lane in used:assert used[lane]<=original_remaining[lane],'ORIGINAL_BLOCK_CUMULATIVE_TIME_EXHAUSTED'
 return dict(block=block,seconds=used,unique_native_phases=len(seen),native_phase_keys=list(seen),no_per_endpoint_compute_charge=True)

def adoption(plan,sources,commits,remaining,charge_receipt):
 assert len(sources)==2 and len({s['true_pair_compute_pid']for s in sources.values()})==1
 assert len({json.dumps(s['native_compute_identity'],sort_keys=True)for s in sources.values()})==1
 for d,s in sources.items():
  assert s['launch']==sources[plan['days'][0]]['launch']and s['exit']==sources[plan['days'][0]]['exit']
  cm=B.doc(B.checked(commits[d]));assert cm['keys']==107 and cm['source_group']['day']==d
 out=V.merge_source(plan,sources,commits,remaining);out.update(time_charge=charge_receipt,no_synthetic_per_day_native_exit=True,parent_requires_explicit_pair_adoption=True,not_original_block_complete=True)
 return out
