"""Single-use private annual binder; admission precedes all original annual activity."""
import ast
from binding import p,OwnedCodec,load_catalogue,admission

def bind(annual,*,codec,owner_ref,plan_ref,writer,catalogue,policy_ref,invocation_ref,level=9):
    source=open(annual.__file__).read();node=next(n for n in ast.parse(source).body if isinstance(n,ast.FunctionDef)and n.name=='run');original=ast.get_source_segment(source,node)
    site='batch,codec,rt,frame=base.runtime(req)';profile="commit=metadata|dict(keys=len(rows),canonical=hash_expected,states=dict(Counter(r['status'] for r in rows)))"
    p.need(original.count(site)==original.count(profile)==1,'EXACT_TWO_PRIVATE_ANNUAL_SITES')
    updated=original.replace(site,site+'\n    codec=PRIVATE_FACADE(codec)').replace(profile,profile[:-1]+',publication_storage_profile=codec.policy.ref())')
    p.need(updated.replace(site+'\n    codec=PRIVATE_FACADE(codec)',site).replace(profile[:-1]+',publication_storage_profile=codec.policy.ref())',profile)==original,'OTHER_ANNUAL_SOURCE_UNCHANGED')
    sealed=load_catalogue(codec,catalogue);policy=p.control(p.Pin.parse(policy_ref));p.need(policy==p.profile(codec,level),'BOUND_CODEC_POLICY_PROFILE');held=[];used=False
    def factory(runtime_codec):
        p.need(len(held)==1 and p.profile(runtime_codec,level)==policy,'ACTUAL_RUNTIME_CODEC_PROFILE')
        return held[0]
    ns=dict(vars(annual));ns['PRIVATE_FACADE']=factory;exec(compile(updated,annual.__file__+':V3_PREBOUND_PRIVATE_WRITER','exec'),ns)
    def run(req,out,*,appointments,targets,stop_after=None,reference=None):
        nonlocal used
        p.need(not used,'SINGLE_USE_BINDER_REBIND_FOR_RESUME');used=True
        admission(owner_ref,plan_ref,writer,policy_ref,invocation_ref,sealed['manifest'],req,out,appointments,targets,stop_after,reference)
        # Acquire the unique lease and recheck sealed bytes before original runtime.
        value=OwnedCodec(codec,owner_ref=owner_ref,plan_ref=plan_ref,writer=writer,catalogue=sealed,policy_ref=policy_ref,level=level);held.append(value)
        try:return ns['run'](req,out,appointments=appointments,targets=targets,stop_after=stop_after,reference=reference)
        finally:value.close()
    return run,dict(sites=2,single_use=True,pre_runtime_admission=True,private_namespace=True,window_shared=False,factor_execution_started=False)
