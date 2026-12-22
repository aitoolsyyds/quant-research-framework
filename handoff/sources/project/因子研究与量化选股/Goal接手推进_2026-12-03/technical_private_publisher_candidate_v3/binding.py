"""Exact sealed catalogue and pre-annual invocation bindings. No factor execution."""
from pathlib import Path
from dataclasses import asdict
import importlib.util,sys,copy,json
H=Path(__file__).resolve().parent
spec=importlib.util.spec_from_file_location('_publisher_v2_unchanged',H.parent/'technical_private_publisher_candidate_v2/guard.py')
v2=importlib.util.module_from_spec(spec);sys.modules[spec.name]=v2;spec.loader.exec_module(v2)
p=v2.p
VERSION='EXACT_SEALED_CATALOGUE_AND_PRE_ANNUAL_BINDING_V3'

def freeze_copies(codec,folder,commit_ref,window,validator):
    catalogue=v2.freeze_copies(codec,folder,commit_ref,window,validator)
    old=p.control(p.Pin.parse(catalogue['manifest']))
    obj=dict(version=VERSION,records=old['records'],blobs=[asdict(b)for b in catalogue['blobs']],shared_window=False)
    ref=v2.save(Path(folder)/'SEALED_CATALOGUE_V3.json',obj)
    v2.seal(Path(ref['path']))
    return dict(manifest=ref,identity=v2.identity(Path(ref['path'])),blobs=tuple(catalogue['blobs']))

def parse_blob(value):
    p.need(set(value)=={'kind','schema_sha256','profile_sha256','payload','commit','ready','policy'},'EXACT_BLOB_FIELDS')
    return p.Blob(value['kind'],value['schema_sha256'],value['profile_sha256'],*[p.Pin.parse(value[k])for k in ['payload','commit','ready','policy']])

def load_catalogue(codec,catalogue):
    p.need(set(catalogue)=={'manifest','identity','blobs'},'EXACT_CATALOGUE_HANDLE')
    ref=p.Pin.parse(catalogue['manifest']);obj=p.control(ref)
    p.need(set(obj)=={'version','records','blobs','shared_window'}and obj['version']==VERSION and obj['shared_window']is False,'V3_SEALED_FORMAT')
    p.need(v2.identity(Path(ref.path))==catalogue['identity']and catalogue['identity']['mode']==0o444,'SEALED_MANIFEST_IDENTITY')
    blobs=tuple(parse_blob(x)for x in obj['blobs'])
    p.need(len(blobs)<=p.PublisherCodec.MAX_BLOBS and all(b.kind in v2.KINDS for b in blobs),'SEVEN_TYPES_NO_WINDOW')
    p.need(all(type(b)is p.Blob for b in catalogue['blobs'])and [asdict(b)for b in catalogue['blobs']]==obj['blobs'],'EXTERNAL_BLOBS_EXACT_SEALED_MANIFEST')
    needed={x.path:x.ref()for b in blobs for x in [b.payload,b.commit,b.ready,b.policy]}
    records={}
    for r in obj['records']:
        p.need(set(r)=={'pin','identity'},'EXACT_READONLY_RECORD')
        x=p.Pin.parse(r['pin']);p.need(x.path not in records,'UNIQUE_READONLY_RECORD_PATH');records[x.path]=r
        p.need(v2.identity(Path(x.path))==r['identity']and r['identity']['mode']==0o444 and p.pin(Path(x.path))==x,'READONLY_RECORD_IDENTITY_MODE_SHA')
    p.need(set(records)==set(needed)and all(records[k]['pin']==value for k,value in needed.items()),'EXACT_BLOB_CONTROL_PAYLOAD_RECORD_CLOSURE')
    for b in blobs:
        actual=p.blob_from_published(codec,b.kind,b.payload.ref(),b.commit.ref(),b.ready.ref(),b.policy.ref())
        p.need(actual==b,'ACTUAL_TYPED_SCHEMA_PROFILE_BLOB_BINDING')
    # No mutable caller alias is retained.
    return dict(manifest=ref.ref(),identity=copy.deepcopy(catalogue['identity']),blobs=blobs)

class OwnedCodec(v2.OwnedCodec):
    def __init__(self,codec,**kwargs):
        self.validation_codec=codec
        kwargs['catalogue']=load_catalogue(codec,kwargs['catalogue'])
        super().__init__(codec,**kwargs)
    def _check_catalogue(self):
        load_catalogue(self.validation_codec,self.cat)

def target_object(targets):
    p.need(type(targets)is dict and all(type(k)is int and type(v)is list and v and all(type(d)is str for d in v)and v==sorted(set(v))for k,v in targets.items()),'EXACT_NATIVE_ORDERED_TARGETS')
    return {str(k):v for k,v in sorted(targets.items())}

def request_pins(value):
    found={}
    def visit(x):
        if type(x)is dict:
            if set(x)=={'path','bytes','sha256'}:
                pin=p.Pin.parse(x);p.need(pin.path not in found or found[pin.path]==pin.ref(),'UNAMBIGUOUS_SOURCE_PIN');found[pin.path]=pin.ref()
            else:
                for child in x.values():visit(child)
        elif type(x)is list:
            for child in x:visit(child)
    visit(value)
    return [found[k]for k in sorted(found)]

def admission(owner_ref,plan_ref,writer,policy_ref,invocation_ref,catalogue_ref,req,out,appointments,targets,stop_after,reference):
    """No original annual/runtime call until every frozen invocation field is checked."""
    owner=p.control(p.Pin.parse(owner_ref));plan=p.control(p.Pin.parse(plan_ref));inv=p.control(p.Pin.parse(invocation_ref))
    p.need(owner['plan']==plan_ref and owner['writer']==writer==plan['writer']and owner['scope']==plan['scope']and owner['publication_token']==plan['publication_token'],'PRE_ANNUAL_OWNER_PLAN_WRITER')
    root=Path(owner_ref['path']).parent
    p.need(plan['output_root']==str(root)and v2.identity(root)==owner['root_identity']and v2.identity(root/'output')==owner['output_identity'],'PRE_ANNUAL_DIRECTORY_IDENTITY')
    p.need(set(inv)=={'version','scope','request','appointments','targets','source_pins','policy','catalogue','out','stop_after','reference'}and inv['version']==VERSION,'EXACT_INVOCATION_FIELDS')
    p.need(plan['scope']==dict(geometry=inv['scope'],invocation=invocation_ref),'PLAN_EXACT_INVOCATION_AND_GEOMETRY')
    p.need(isinstance(out,Path) and out.is_absolute()and out==out.resolve()and str(out)==inv['out']==str(root/'output'),'PRE_ANNUAL_EXACT_OUTPUT')
    frozen_req=p.control(p.Pin.parse(inv['request']))
    p.need(type(req)is dict and p.wire(req)==p.wire(frozen_req),'PRE_ANNUAL_EXACT_REQUEST')
    p.need(p.wire(appointments)==p.wire(inv['appointments'])and target_object(targets)==inv['targets'],'PRE_ANNUAL_APPOINTMENTS_TARGET_GEOMETRY')
    p.need(stop_after==inv['stop_after']and type(stop_after)is type(inv['stop_after'])and reference is None and inv['reference']is None,'PRE_ANNUAL_STOP_REFERENCE_CONTRACT')
    p.need(inv['source_pins']==request_pins(frozen_req),'PRE_ANNUAL_ALL_REQUEST_SOURCE_PINS')
    for ref in inv['source_pins']:
        p.need(p.pin(Path(ref['path'])).ref()==ref,'PRE_ANNUAL_SOURCE_PIN_DRIFT')
    p.need(inv['catalogue']==catalogue_ref,'PRE_ANNUAL_EXACT_CATALOGUE_PIN')
    p.need(inv['policy']==policy_ref,'PRE_ANNUAL_EXACT_POLICY_PIN');p.control(p.Pin.parse(policy_ref))
    return inv
