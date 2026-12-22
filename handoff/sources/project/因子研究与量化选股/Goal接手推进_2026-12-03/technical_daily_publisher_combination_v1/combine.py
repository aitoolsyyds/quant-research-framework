"""One private AST lifecycle: frozen daily builder + two publisher sites, no source fiction."""
from pathlib import Path
from types import FunctionType,SimpleNamespace
import ast,copy,inspect,importlib.util,sys,hashlib
H=Path(__file__).resolve().parent;G=H.parent;D=G/'technical_daily_compact_assembly_candidate_v4';V=G/'technical_private_publisher_candidate_v3'
sys.path.insert(0,str(D));sys.path.insert(0,str(V))
from binding import p,OwnedCodec,load_catalogue,admission
import assembly
p.need(Path(assembly.__file__).resolve()==D/'assembly.py','EXACT_FROZEN_DAILY_ASSEMBLY_MODULE')
from assembly import CompactDays
from bounded_reader import Reader,private_function
s=importlib.util.spec_from_file_location('_frozen_daily_adapter_combination',D/'adapter.py');daily=importlib.util.module_from_spec(s);s.loader.exec_module(daily)

def combined_function(original_run,reader,wire_book):
    # Capture the AST from the real frozen builder just before it compiles it.
    # No inspect of generated function, linecache insertion, or fake frozen source.
    source=inspect.getsource(daily.bind);node=ast.parse(source).body[0];before=copy.deepcopy(node)
    places=[i for i,n in enumerate(node.body)if isinstance(n,ast.Expr)and ast.unparse(n)== 'ast.fix_missing_locations(fn)']
    p.need(len(places)==1,'ONE_REAL_DAILY_PRECOMPILE_CAPTURE_SITE');index=places[0];node.body.insert(index,ast.parse('CAPTURE(fn)').body[0]);restored=copy.deepcopy(node);del restored.body[index];p.need(ast.dump(restored,include_attributes=False)==ast.dump(before,include_attributes=False),'FROZEN_DAILY_BUILDER_ONLY_CAPTURE_HOOK')
    captured=[];ns=dict(vars(daily),CAPTURE=lambda fn:captured.append(copy.deepcopy(fn)));ast.fix_missing_locations(node);exec(compile(ast.Module(body=[node],type_ignores=[]),str(D/'adapter.py')+':PRIVATE_AST_CAPTURE','exec'),ns);generated=ns['bind'](original_run);p.need(len(captured)==1,'EXACT_GENERATED_AST');fn=captured[0];baseline=copy.deepcopy(fn)
    runtime=[i for i,n in enumerate(fn.body)if isinstance(n,ast.Assign)and ast.unparse(n)=='batch, codec, rt, frame = base.runtime(req)'];p.need(len(runtime)==1,'ONE_RUNTIME_CODEC_SITE');ri=runtime[0];fn.body.insert(ri+1,ast.parse('codec=PRIVATE_FACADE(codec)').body[0])
    commits=[n for n in ast.walk(fn)if isinstance(n,ast.Assign)and ast.unparse(n)=="commit = metadata | dict(keys=len(grid), canonical=hash_expected, states=dict(Counter(compact['facts']['status'].to_pylist())))"]
    p.need(len(commits)==1,'ONE_DAILY_COMMIT_PROFILE_SITE');commit=commits[0];commit.value.right.keywords.append(ast.keyword(arg='publication_storage_profile',value=ast.parse('codec.policy.ref()',mode='eval').body))
    proof=copy.deepcopy(fn);del proof.body[ri+1];pc=next(n for n in ast.walk(proof)if isinstance(n,ast.Assign)and isinstance(n.value,ast.BinOp)and isinstance(n.value.right,ast.Call)and any(k.arg=='publication_storage_profile'for k in n.value.right.keywords));pc.value.right.keywords=[k for k in pc.value.right.keywords if k.arg!='publication_storage_profile'];p.need(ast.dump(proof,include_attributes=False)==ast.dump(baseline,include_attributes=False),'DAILY_AST_ONLY_TWO_PUBLISHER_SITES')
    private=dict(generated.__globals__,read_committed=reader,Book=wire_book);ast.fix_missing_locations(fn);exec(compile(ast.Module(body=[fn],type_ignores=[]),original_run.__code__.co_filename+':PRIVATE_DAILY_PUBLISHER_COMBINATION','exec'),private)
    report=dict(daily_builder_source=p.pin(D/'adapter.py').ref(),original_source=p.pin(Path(original_run.__code__.co_filename)).ref(),daily_ast_sha256=hashlib.sha256(ast.dump(baseline,include_attributes=False).encode()).hexdigest(),composed_ast_sha256=hashlib.sha256(ast.dump(fn,include_attributes=False).encode()).hexdigest(),restored_daily_ast_equal=True,publisher_sites=2,daily_math_guard_reused=True,generated_source_not_inspected=True)
    return private[original_run.__name__],report

def bind(original_run,entry,reader,wire_book,*,codec,owner_ref,plan_ref,writer,catalogue,policy_ref,invocation_ref,level=9):
    run,proof=combined_function(original_run,reader,wire_book);sealed=load_catalogue(codec,catalogue);policy=p.control(p.Pin.parse(policy_ref));p.need(policy==p.profile(codec,level),'EXACT_PRIVATE_CODEC_POLICY');held=[];used=False
    def factory(runtime_codec):
        p.need(len(held)==1 and p.profile(runtime_codec,level)==policy,'ACTUAL_RUNTIME_CODEC_PROFILE');return held[0]
    run.__globals__['PRIVATE_FACADE']=factory
    check=SimpleNamespace(**(vars(entry)|dict(read_committed=reader,check_product=private_function(entry.check_product,reader))))
    p.need(run.__globals__['read_committed']is reader and check.check_product.__globals__['read_committed']is reader,'PUBLISH_RESUME_INDEPENDENT_READER_ONE_BINDING')
    def invoke(req,out,*,appointments,targets,stop_after=None,reference=None):
        nonlocal used
        p.need(not used,'SINGLE_USE_COMBINATION_REBIND_FOR_RECOVERY');used=True
        admission(owner_ref,plan_ref,writer,policy_ref,invocation_ref,sealed['manifest'],req,out,appointments,targets,stop_after,reference)
        value=OwnedCodec(codec,owner_ref=owner_ref,plan_ref=plan_ref,writer=writer,catalogue=sealed,policy_ref=policy_ref,level=level);held.append(value)
        try:return run(req,out,appointments=appointments,targets=targets,stop_after=stop_after,reference=reference)
        finally:value.close()
    return invoke,check,proof
