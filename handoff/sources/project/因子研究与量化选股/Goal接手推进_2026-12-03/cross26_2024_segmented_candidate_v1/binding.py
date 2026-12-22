"""Private path bindings of frozen V6 functions; original math/check/receipt code objects."""
from pathlib import Path
from types import FunctionType,SimpleNamespace
import importlib.util,sys,json
H=Path(__file__).absolute().parent;G=H.parent;V=G/'cross26_block_continuation_candidate_v6';I=G/'cross26_ns2_input_candidate_v1';OWN=I/'scopes/2024/bucket_00';SCOPE='cross26.00.2024'
sys.path.insert(0,str(V))
def load(p,n):
 s=importlib.util.spec_from_file_location(n,p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m
def reuse(fn,extra):return FunctionType(fn.__code__,fn.__globals__|extra,fn.__name__,fn.__defaults__,fn.__closure__)
import receipts as OR
# Every receipt function shares one private global dictionary, no global source module mutation.
rns=vars(OR).copy();rns.update(HERE=H,PROGRAM=H/'pair_validation.py',SEGMENT_PROGRAM=H/'execution.py',RELEASE=H/'RELEASE.json',GOAL=G)
for name,fn in vars(OR).items():
 if isinstance(fn,FunctionType) and fn.__module__==OR.__name__:rns[name]=FunctionType(fn.__code__,rns,fn.__name__,fn.__defaults__,fn.__closure__)
R=SimpleNamespace(**rns);pin,checked,doc,need=R.pin,R.checked,R.doc,R.need
P=load(V/'pair_validation.py','_original_v6_pairchecker2024');E=load(V/'execution.py','_original_v6_execution2024');C=load(G/'cross26_2011_segmented_controller_candidate_v1/controller.py','_original_c2024');M=load(G/'cross26_2024_production_execution_v1/recover.py','_adopted2024_production_roles')
def verify_release():
 for r in doc(pin(H/'RELEASE.json'))['pins']:checked(r)
def input_gate():
 verify_release();M.input_admission();M.expected_admission();a,m=M.sources();r,b=a.context(OWN);need(r['scope']['year']=='2024' and r['scope']['bucket']==0 and b['shape']==[3024,503,5],'ONLY_ADOPTED2024_BUCKET00_NS2');return r,b

def job(task):
 need(task==SCOPE,'EXACT2024_SCOPE');r,b=input_gate();s=doc(pin(OWN/'PRESPECIFIED_SAMPLES.json'));return dict(scope=SCOPE,year='2024',bucket=0,owner=str(OWN),keys=s['full_output_keys'])

def source_module(path,name):
 # Reuse the already-reviewed production_loader, not a new NS2 interpretation.
 r,b=input_gate();a,m=M.sources();calendar=doc(r['input']['calendar'])['calendar'];return M.production_loader(E.module,a,r,calendar)(path,name)

def context(plan):
 r,g,c=E.context(plan);adopted,_=input_gate();need(r==adopted and plan['request']==pin(OWN/'REQUEST.json') and plan['gold']==pin(OWN/'GOLD_READY.json') and plan['shared_manifest']==pin(OWN/'shared_market/INPUT_READY.json'),'STRICT2024_ADOPTED_SCOPE_BINDING');return r,g,c
segment=reuse(E.segment,dict(module=source_module,context=context,segment_invocation=R.segment_invocation,SEGMENT_PROGRAM=H/'execution.py',RELEASE=H/'RELEASE.json'))
collect=reuse(E.collect,dict(context=context,collect_receipt=R.collect_receipt))
validate=reuse(P.validate,dict(program_contract=R.program_contract,bound=reuse(P.bound,dict(output_contract=R.output_contract,failure_contract=R.failure_contract)),PROGRAM=H/'pair_validation.py',RELEASE=H/'RELEASE.json'))
make_validation=reuse(C.make_validation,dict(V=H,segment_invocation=R.segment_invocation))
validated_job=reuse(C.validated_job,dict(collect_receipt=R.collect_receipt))
run_segments=reuse(C.run_segments,dict(H=H,original=SimpleNamespace(job=job),make_validation=make_validation,validated_job=validated_job,segment_invocation=R.segment_invocation))
full_collect_plan=reuse(C.full_collect_plan,dict(V=H,validated_job=validated_job))
supervisor_factory=reuse(C.supervisor_factory,dict(H=H))
