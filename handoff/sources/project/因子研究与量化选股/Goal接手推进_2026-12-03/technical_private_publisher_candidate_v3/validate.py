"""Native artificial annual admission and accepted-table copy fixtures, no factor."""
from binding import *
import resource
from types import SimpleNamespace
from dataclasses import replace
from annual_bridge import bind
V1=H.parent/'technical_private_publisher_candidate_v1';sys.path.insert(0,str(V1));from test_support import codec
G=H.parent;sys.path.insert(0,str(G.parent/'本地自动流水线_2026-12-03/technical_adapter/price265_full_native_adapter_v1'));sys.path.insert(0,str(G.parent/'本地自动流水线_2026-12-03/tech265_capacity_checkpoint_wire_v2'));import compact;from wire_book import WireBook
c=codec();folder=H/'actual_fixture_final';folder.mkdir();source=json.loads((V1/'FUNCTIONAL_RESULT.json').read_text())['cases'][0];cr=source['outputs'][0];old=p.control(p.Pin.parse(cr));window=c.Window(c.table_from_pin(old['window'],'window',16<<20));reads=[];checks=[]
def verify(commit,where,win):
    keys,_=compact.read_committed(c,commit,where,WireBook(c),win,absorb=True);p.need(len(keys)==old['keys'],'FULL_ORIGINAL_READBACK');reads.append(len(keys))
cat=freeze_copies(c,folder/'copied_catalogue',cr,window,verify);policy=cat['blobs'][0].policy.ref()
def reject(name,fn):
    try:fn()
    except Exception as e:checks.append(dict(check=name,error=type(e).__name__,reason=str(e)));return
    raise AssertionError('EXPECTED_REJECTION:'+name)
# Real writable valid v1 Blob mixed with v3 sealed catalogue must reject.
v1blob=p.blob_from_published(c,cat['blobs'][0].kind,old['tables'][cat['blobs'][0].kind],cr,p.pin(Path(cr['path']).parent/'READY.json').ref(),old['publication_storage_profile'])
bad=dict(cat,blobs=(v1blob,)+cat['blobs'][1:]);reject('sealed_manifest_plus_writable_other_blob',lambda:load_catalogue(c,bad))
for field in ['kind','schema_sha256','profile_sha256','payload','commit','ready','policy']:
    b=cat['blobs'][0];value=('bad'if field in ['kind','schema_sha256','profile_sha256']else p.Pin(b.payload.path,b.payload.bytes,'0'*64));mixed=replace(b,**{field:value});reject('all_blob_field_binding_'+field,lambda mixed=mixed:load_catalogue(c,dict(cat,blobs=(mixed,)+cat['blobs'][1:])))
load_catalogue(c,cat)
# Artificial original annual with the exact two source sites; increments counter first.
annual_path=folder/'artificial_annual.py';annual_path.write_text('''def run(req,out,*,appointments,targets,stop_after=None,reference=None):
    CALLS.append('ORIGINAL_ANNUAL_ENTERED')
    base=BASE
    batch,codec,rt,frame=base.runtime(req)
    rows=[]
    metadata={}
    commit=metadata|dict(keys=len(rows),canonical=hash_expected,states=dict(Counter(r['status'] for r in rows)))
    return commit
''')
calls=[]
def runtime(req):calls.append('RUNTIME_ENTERED');return None,c,None,None
annual=SimpleNamespace(__file__=str(annual_path),CALLS=calls,BASE=SimpleNamespace(runtime=runtime),hash_expected='fixture',Counter=__import__('collections').Counter)
source_meta=v2.save(folder/'SOURCE_METADATA.json',dict(artificial=True));req=dict(mode='ARTIFICIAL_NO_FACTOR',source=source_meta,year=2010,bucket=0);request=v2.save(folder/'REQUEST.json',req);targets={999999:['2010-01-04']};appointments=[dict(observation_session='2010-01-04',kind='ARTIFICIAL')];root=folder/'owner';inv=v2.save(folder/'INVOCATION.json',dict(version=VERSION,scope=dict(bucket=0,year=2010,native=999999,block=0,artificial=True),request=request,appointments=appointments,targets=target_object(targets),source_pins=request_pins(req),policy=policy,catalogue=cat['manifest'],out=str(root/'output'),stop_after=None,reference=None));plan=v2.save(folder/'PLAN.json',dict(scope=dict(geometry=p.control(p.Pin.parse(inv))['scope'],invocation=inv),output_root=str(root),writer='fixture-one',publication_token='REDACTED'));owner=v2.create_owner(root,plan,'fixture-one')
def bound():return bind(annual,codec=c,owner_ref=owner,plan_ref=plan,writer='fixture-one',catalogue=cat,policy_ref=policy,invocation_ref=inv)[0]
def attempt(**changes):
    args=dict(req=copy.deepcopy(req),out=root/'output',appointments=copy.deepcopy(appointments),targets=copy.deepcopy(targets));args.update(changes);bound()(**args)
for name,args in [('wrong_req',dict(req=req|dict(year=2011))),('wrong_out',dict(out=folder/'outside')),('wrong_targets',dict(targets={999999:['2010-01-05']})),('wrong_appointments',dict(appointments=[])),('wrong_stop',dict(stop_after=1)),('unsupported_reference',dict(reference=lambda *a:None))]:
    reject(name,lambda args=args:attempt(**args));p.need(calls==[],'REJECT_BEFORE_ORIGINAL_ANNUAL_AND_RUNTIME')
# Pins drifting fail before original annual, with source restored only in own fixture.
meta=Path(source_meta['path']);saved=meta.read_bytes();meta.write_bytes(saved+b' ');reject('source_pin_drift_pre_annual',lambda:attempt());p.need(not calls,'SOURCE_DRIFT_NO_RUNTIME');meta.write_bytes(saved)
alt=v2.save(folder/'OTHER_POLICY.json',p.control(p.Pin.parse(policy)));reject('wrong_policy_path_pre_annual',lambda:bind(annual,codec=c,owner_ref=owner,plan_ref=plan,writer='fixture-one',catalogue=cat,policy_ref=alt,invocation_ref=inv)[0](req,root/'output',appointments=appointments,targets=targets));p.need(not calls,'POLICY_MISMATCH_NO_RUNTIME')
altcatpath=folder/'OTHER_VALID_CATALOGUE.json';altcatref=v2.save(altcatpath,p.control(p.Pin.parse(cat['manifest'])));v2.seal(altcatpath);altcat=dict(cat,manifest=altcatref,identity=v2.identity(altcatpath))
reject('valid_other_catalogue_pin_pre_annual',lambda:bind(annual,codec=c,owner_ref=owner,plan_ref=plan,writer='fixture-one',catalogue=altcat,policy_ref=policy,invocation_ref=inv)[0](req,root/'output',appointments=appointments,targets=targets));p.need(not calls,'CATALOGUE_MISMATCH_NO_RUNTIME')
run=bound();run(req,root/'output',appointments=appointments,targets=targets);p.need(calls==['ORIGINAL_ANNUAL_ENTERED','RUNTIME_ENTERED'],'VALID_EXACT_INVOCATION_ONLY');reject('single_use_explicit',lambda:run(req,root/'output',appointments=appointments,targets=targets));p.need(len(calls)==2,'NO_SECOND_RUNTIME')
# Rebind explicit recovery instance is admitted; no new factor or existing overwrite.
bound()(req,root/'output',appointments=appointments,targets=targets);p.need(len(calls)==4,'EXPLICIT_REBIND_RECOVERY')
writer=OwnedCodec(c,owner_ref=owner,plan_ref=plan,writer='fixture-one',catalogue=cat,policy_ref=policy);refs={}
for kind,ref in old['tables'].items():refs[kind]=writer.write_parquet(writer.root/(kind+'.parquet'),c.pq.read_table(ref['path'],use_threads=False))
new=old|dict(tables=refs,publication_storage_profile=policy);verify(new,writer.root,window);v2.save(writer.root/'COMMIT.json',new);p.need(all(e['shared']for e in writer.events),'ALL_SEVEN_SEALED_SHARED');writer.close()
real_path=G.parent/'本地自动流水线_2026-12-03/technical_adapter/price265_full_native_adapter_v1/annual.py'
bind(SimpleNamespace(__file__=str(real_path)),codec=c,owner_ref=owner,plan_ref=plan,writer='fixture-one',catalogue=cat,policy_ref=policy,invocation_ref=inv)
result=dict(real_annual_bridge_source_compiled_not_run=True,status='V3_EXACT_SEALED_BLOBS_AND_PRE_ANNUAL_BINDINGS_NATIVE_FIXTURES_PASSED',checks=checks,artificial_annual_calls=calls,readback_keys=reads,catalogue=cat['manifest'],factor_calls=0,new_quote_reads=0,real_annual_calls=0,old_production_changes=0,pilot_started=False,peak_rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss);v2.save(H/'RESULT_FINAL.json',result);print(json.dumps({k:result[k]for k in ['status','readback_keys','peak_rss','factor_calls','real_annual_calls']}))
