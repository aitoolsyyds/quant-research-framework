"""Prepare-only private annual.run two-site codec/profile binding; never invokes run."""
import ast
from guard import p,OwnedCodec

def bind(annual,*,owner_ref,plan_ref,writer,catalogue,policy_ref,level=9):
    source=open(annual.__file__).read();node=next(n for n in ast.parse(source).body if isinstance(n,ast.FunctionDef)and n.name=='run');original=ast.get_source_segment(source,node)
    site='batch,codec,rt,frame=base.runtime(req)';profile="commit=metadata|dict(keys=len(rows),canonical=hash_expected,states=dict(Counter(r['status'] for r in rows)))"
    p.need(original.count(site)==original.count(profile)==1,'EXACT_TWO_PRIVATE_ANNUAL_SITES');updated=original.replace(site,site+'\n    codec=PRIVATE_FACADE(codec)').replace(profile,profile[:-1]+',publication_storage_profile=codec.policy.ref())')
    p.need(updated.replace(site+'\n    codec=PRIVATE_FACADE(codec)',site).replace(profile[:-1]+',publication_storage_profile=codec.policy.ref())',profile)==original,'ORIGINAL_ANNUAL_OTHER_SOURCE_UNCHANGED');held=[]
    def factory(codec):
        p.need(not held,'ONE_ANNUAL_FACADE');value=OwnedCodec(codec,owner_ref=owner_ref,plan_ref=plan_ref,writer=writer,catalogue=catalogue,policy_ref=policy_ref,level=level);held.append(value);return value
    ns=dict(vars(annual));ns['PRIVATE_FACADE']=factory;exec(compile(updated,annual.__file__+':PRIVATE_OWNER_READONLY_WRITER','exec'),ns)
    def run(*args,**kwargs):
        try:return ns['run'](*args,**kwargs)
        finally:
            for value in held:value.close()
    return run,dict(sites=2,arithmetic_compare_unchanged=True,private_namespace=True,window_shared=False,factor_execution_started=False)
