"""Artificial data/metadata adapters only. Never instantiate factor engine/oracle."""
from pathlib import Path
from datetime import date,datetime,timezone
from types import SimpleNamespace,MethodType
from copy import deepcopy
import json,re,math,ast
import context as c
import private as a
from checkpoint import checkpoint
H=Path(__file__).resolve().parent;N=641563;ORIGIN='ARTIFICIAL_NATIVE_SHAPE'
MASKS=dict(open=897,high=898,low=900,close=776,closeadj=800,closeunadj=832,volume=784)
def raw(d,ordinal,carrier,first=False):
 r=dict(native_security_id=N,date=date.fromisoformat(d),source_namespace_id=2,source_row_id=ordinal,original_row_group=0,original_row_offset=ordinal,field_issue_mask=8 if first else 0,assumed_available_at=datetime(2024,5,14 if first else 15,20,tzinfo=timezone.utc),published_at=None,available_at=None,ticker='BKHA',carrier_row_group=0,carrier_row_offset=carrier,carrier_physical_ordinal=carrier,source_lastupdated_date=date(2024,5,15),ordinary_observation_ready=True)
 for f,mask in MASKS.items():
  v=None if first and f in['open','close']else 10.0;r[f]=v;r[f+'_purpose_quality_ready']=(r['field_issue_mask']&mask)==0;r[f+'_domain_ready']=None if v is None else True
 return r
rows=[raw('2024-05-13',90,0,True),raw('2024-05-14',91,1)]
corpus=[]
for r in rows:
 corpus.append(dict(namespace=2,native=N,date=r['date'].isoformat(),role='COMMON_INSTRUMENT_FIXED_SNAPSHOT_CONFIRMED',ordinary_ready=True,locator='A61_REAL_NS2:'+':'.join(f'{k}={r[k]}'for k in c.AXES),ordinary_evidence_uris=['file:///ARTIFICIAL/identity#0'],source_carrier_uri='file:///ARTIFICIAL/source#0',quality={f:dict(value_state='SOURCE_NULL'if r[f]is None else'FINITE',purpose_ready=r[f+'_purpose_quality_ready'],domain_ready=r[f+'_domain_ready'])for f in c.FIELDS}))
ctx=c.Context(ORIGIN,corpus,dict(path='/ARTIFICIAL/input.json',bytes=1,sha256='a'*64));checks=[]
def reject(name,fn):
 try:fn()
 except(ValueError,AssertionError,KeyError):checks.append(name)
 else:raise AssertionError(name)
ctx.qa(rows,N,'2025-12-31');checks.append('2025_keeps2024_bad_null_first')
reject('cannot_skip_bad_first',lambda:ctx.qa(rows[1:],N,'2025-12-31'))
reject('ns1_rejected',lambda:ctx.qa([dict(rows[0],source_namespace_id=1),rows[1]],N,'2024-05-14'))
reject('unit_native_rejected',lambda:ctx.qa(rows,641785,'2024-05-14'))
reject('ordinary_certificate_cannot_be_removed',lambda:ctx.qa([dict(rows[0],ordinary_observation_ready=None),rows[1]],N,'2024-05-14'))
reject('carrier_ordinal_not_fabricated',lambda:ctx.qa([dict(rows[0],carrier_physical_ordinal=9),rows[1]],N,'2024-05-14'))
# Reverse every exact edit and require exact original source. No mathematical AST site changed.
for key,name,owner,kind in[('bridge','cache_rows',None,'bridge'),('native_api','prepare','NativeAPI','prepare'),('recursive','run',None,'recursive')]:
 original,path=a.text_function(key,name,owner);code=original
 for old,new in a.PATCHES[kind]:assert code.count(old)==1;code=code.replace(old,new)
 for old,new in reversed(a.PATCHES[kind]):assert code.count(new)==1;code=code.replace(new,old)
 assert code==original;checks.append('exact_reversible_source_edits:'+kind)
bridge=a.bridge(ctx);api=SimpleNamespace(origin=ORIGIN);obs,opens=bridge.cache_rows(rows,N,('2024-05-13','2024-05-14'),api,origin=ORIGIN)
assert list(obs)==[r['date']for r in rows]and obs[rows[0]['date']]['values']['close']is None and opens[N,rows[0]['date'],90]is None;checks.append('bridge_does_not_fill_null_or_skip_first')
original_bridge=a.load_source('bridge');reject('original_ns1_bridge_still_rejects_ns2',lambda:original_bridge.cache_rows(rows,N,('2024-05-13','2024-05-14'),api,origin=ORIGIN))
# Compile original prepare unchanged into a capturing fake engine. No factor API is created.
code,path=a.text_function('native_api','prepare','NativeAPI');globals_=dict(check=c.need,date=date,re=re,math=math,REAL='REAL',MAX_DAYS=7400);exec(compile(code,path,'exec'),globals_)
base=SimpleNamespace(origin=ORIGIN,locator_prefix='B54_FIXTURE:',origin_prefix='B54_FIXTURE_',units={f:'ARTIFICIAL_UNIT'for f in c.FIELDS},mod=SimpleNamespace(digest=c.digest),engine=SimpleNamespace(finite=SimpleNamespace(CLOCK=datetime.fromisoformat),prepare=lambda packet:packet));base.prepare=MethodType(globals_['prepare'],base)
proxy=a.ScopedAPI(base,ctx,N);cal=[dict(date='2024-05-13',close_at='2024-05-13T20:00:00+00:00',ready_at='2024-05-14T20:00:00+00:00'),dict(date='2024-05-14',close_at='2024-05-14T20:00:00+00:00',ready_at='2024-05-15T20:00:00+00:00')];prov=dict(origin=ORIGIN,snapshot='B54_FIXTURE_NS2_ARTIFICIAL',calendar_id='B54_FIXTURE_CAL',open_projection_sha='b'*64,base_supply_sha='a'*64)
packet=proxy.prepare(N,cal,obs,opens,provenance=prov);f=packet['rows'][0]['fields'];assert f['close']['value']is None and f['close']['state']=='SOURCE_NULL'and f['open']['value']is None
assert all(':NS2:P:2:641563:0:0:0:0:90:'in cell['locator']for cell in f.values());assert base.locator_prefix=='B54_FIXTURE:';checks.append('private_prepare_keeps_eight_axes_and_original_ns1_instance')
bad=deepcopy(obs);bad[rows[0]['date']]['locator']='SYNTHETIC_A61:P:0:90:90';reject('ns1_locator_not_accepted_by_ns2_prepare',lambda:proxy.prepare(N,cal,bad,opens,provenance=prov))
original_cp=a.load_source('checkpoint');wrapped=checkpoint(original_cp,ctx);folder=H/'ARTIFICIAL_CHECKPOINT_PENDING';folder.mkdir();binding=dict(native=N,end='2024-05-14',origin=ORIGIN);wrapped.save(folder,{N:rows},binding);committed=H/'ARTIFICIAL_CHECKPOINT_COMMITTED';folder.rename(committed);restored,_=wrapped.load(committed,binding)
assert restored[N]==rows and restored[N][0]['ordinary_observation_ready']is True and restored[N][0]['carrier_physical_ordinal']==0;checks.append('original_C94_numeric_wire_plus_six_columns_after_actual_directory_rename')
identity=committed/'NS2_SOURCE_IDENTITY.json';before=identity.read_bytes();identity.write_bytes(before+b' ')
reject('renamed_identity_sidecar_tamper_rejected',lambda:wrapped.load(committed,binding));identity.write_bytes(before)
# Opaque locator windows/book inputs preserve both namespaces without changing wire implementation.
codec=a.load_source('codec');sid=f'SHARADAR:{N}';ns2=packet['rows'][0]['fields']['close']['locator'];ns1='B54_FIXTURE:P:0:90:90:close';window=codec.Window(codec.window({sid:[ns1,ns2]}));assert len(window.ids)==2;checks.append('original_codec_window_no_namespace_collision')
real=c.Context.real();reject('real_profile_inputQA_is_not_profile_adoption',real.require_execution);checks.append('only_source_metadata_loaded_no_factor_engine')
# Boundary accepts the audited instrument prefix, not the generic ns1 archive profile.
from dataclasses import replace
req=dict(ns2_native=N,ns2_input_profile=c.PROFILE,source_role_input=ctx.acceptance_ref,profile_adoption=None,input_complete=ctx.acceptance_ref,native_index=dict(path='/ARTIFICIAL/index.json',bytes=1,sha256='d'*64),target_sha256='c'*64)
windowmeta=dict(path='/ARTIFICIAL/frame.parquet',cache_row_group=0,day_start='2024-05-13',day_end='2024-05-14',rows=2,hash='e'*64,part_sha256='f'*64)
nplan=dict(observations={str(N):dict(windows=[windowmeta])},natives_without_observations=[])
class FakeVerifiedFrames:
 def __init__(self,data):self.used=set();self.data=data
 def native(self,n,end):self.used.add((windowmeta['path'],0));return self.data
raw_,boundary,windows=ctx.frame_boundary(req,FakeVerifiedFrames(rows),nplan,N,['2024-05-14'],cal,ORIGIN)
assert boundary.coverage_start=='2024-05-13'and boundary.calendar_start=='2024-05-13'and ctx.anchor(proxy,boundary,cal,obs,prov)=='2024-05-13';checks.append('physical_start_is_ordinary_start_not_1997_or_IPO')
reject('ns1_boundary_not_accepted',lambda:ctx.anchor(proxy,replace(boundary,namespace=1),cal,obs,prov))
reject('wrong_physical_start_not_accepted',lambda:ctx.anchor(proxy,replace(boundary,coverage_start='1997-12-31'),cal,obs,prov))
reject('later_good_row_cannot_be_anchor',lambda:ctx.anchor(proxy,replace(boundary,earliest_observed_date='2024-05-14'),cal,obs,prov))
reject('frame_prefix_cannot_drop_first_bad_row',lambda:ctx.frame_boundary(req,FakeVerifiedFrames(rows[1:]),nplan,N,['2024-05-14'],cal,ORIGIN))
naive=[dict(x,close_at=x['close_at'].replace('+00:00',''),ready_at=x['ready_at'].replace('+00:00',''))for x in cal]
reject('naive_model_calendar_rejected',lambda:ctx.anchor(proxy,boundary,naive,obs,prov))
# No producer/recursive/annual numerical call in this test suite.
with(H/'TEST_RESULT.json').open('x')as f:json.dump(dict(status='NS2_PRIVATE_INPUT_ADAPTER_ARTIFICIAL_ADVERSARIAL_TESTS_PASSED',checks=checks,check_count=len(checks),actual_quote_reads=0,actual_factor_api_instances=0,factor_calls=0,oracle_calls=0,real_profile_adopted=False,formal_credit=0),f,ensure_ascii=False,indent=2)
print(json.dumps(dict(checks=len(checks),factor_calls=0,oracle_calls=0,real_profile_adopted=False)))
