"""Exact original annual/candidate classes, source metadata only, no annual run."""
import sys,os,json,ast,inspect
from pathlib import Path
from dataclasses import replace
from types import SimpleNamespace
from copy import deepcopy
from threading import RLock
import production as p
from scope_factory import bind_scope,NUMERIC_PROFILE
checks=[]
def deny(event,args):
 if event=='open'and isinstance(args[0],(str,bytes,os.PathLike))and Path(os.fsdecode(args[0])).suffix in['.parquet','.npz','.npy']:raise PermissionError('SCOPE_TEST_NO_PAYLOAD')
sys.addaudithook(deny)
def reject(label,fn):
 try:fn()
 except(ValueError,AssertionError,KeyError):checks.append(label)
 else:raise AssertionError(label)
for bucket in[27,30]:
 for year in['2024','2025']:
  own=p.scope_path(bucket,year,'ns2');m=p.binding(own,metadata_only=True);native,=map(int,p.doc(own/'TARGETS.json')['targets']);annual,entry,book,base,req,spec,oracle,targets=m.basis(native)
  # Read private factory's untouched original-annual function globals directly.
  runvars=inspect.getclosurevars(annual.run).nonlocals;fn=runvars['fn'];private_match=fn.__globals__['MATCH'];candidate=private_match.candidate
  original_match=inspect.getclosurevars(m.basis).nonlocals['base_basis'].__globals__.get('annual')
  import annual as source_annual
  original=source_annual.MATCH.candidate
  assert candidate is not original and candidate.Scope is original.Scope and candidate.Reuse is original.Reuse and candidate.using_reuse is original.using_reuse and source_annual.MATCH is not private_match;checks.append(f'original_class_private_MATCH:{bucket}/{year}')
  ctx=runvars['context'];context=sys.modules['context'];endpoint=candidate.endpoint_scope
  prov=dict(origin='REAL',snapshot=req['snapshot'],calendar_id='B54_REAL_CAL_'+req['calendar']['sha256'],open_projection_sha=req['native_index']['sha256'],base_supply_sha=req['input_manifest_sha256'])
  api=SimpleNamespace(origin='REAL',mod=SimpleNamespace(digest=lambda x:'PACKET_DIGEST_SENTINEL'))
  index=p.doc(req['native_index']['path']);full=[w for w in index['observations'][str(native)]['windows']if w['day_start']<=targets[native][-1]]
  def boundary(end):
   first=ctx.first[native]if ctx.first[native]<=end else None
   return context.NS2Boundary('REAL',native,2,ctx.first[native],end,context.PROFILE,f'{context.PROFILE}:{ctx.acceptance_ref["sha256"]}:{native}',ctx.acceptance_ref['sha256'],req['native_index']['sha256'],req['target_sha256'],context.digest([w for w in full if w['day_start']<=end]),first,'1997-12-31',ctx.source_role_sha,ctx.acceptance_ref['sha256'],ctx.rows[native,first]['locator']if first else None)
  b=boundary(targets[native][-1]);scope=endpoint(api,b,prov,NUMERIC_PROFILE)
  assert type(scope)is original.Scope and scope.namespace==2 and scope.prepared_snapshot==req['snapshot']+'_PACKET_DIGEST_SENTINEL';checks.append(f'packet_original_digest_exact:{bucket}/{year}')
  rt=SimpleNamespace(modules={},ht_cache={},cert_cache={});fake_api=SimpleNamespace(engine=SimpleNamespace(runtime=rt,recursive=SimpleNamespace(checked=lambda *a:None)),mod=SimpleNamespace(LOCK=RLock()))
  with candidate.using_reuse(fake_api,scope)as pool:
   assert pool.scope.namespace==2;pool.check_key((f'SHARADAR:{native}',scope.prepared_snapshot,scope.calendar_id,0,1));pool.require_scope(scope)
   reject(f'{bucket}/{year}:reuse_ns1_scope',lambda:pool.require_scope(replace(scope,namespace=1)))
   pool.get(('fixture',),[1.0],lambda:'OPAQUE');assert all(k[0].namespace==2 for k in pool.trajectories)
  assert not hasattr(rt,'ht')and not hasattr(rt,'stc')and not hasattr(rt,'rsi');checks.append(f'actual_factory_original_Reuse_install_restore:{bucket}/{year}')

  for end in[targets[native][0],targets[native][-1]]:
   assert endpoint(api,boundary(end),prov,NUMERIC_PROFILE)==scope
  checks.append(f'full_and_clip_same_scope:{bucket}/{year}')
  # Bindings freeze data; later mutation of the caller's request/targets does not change it.
  rq=deepcopy(req);ts=deepcopy(targets);frozen=bind_scope(original,ctx,rq,ts);rq['snapshot']='MUTATED';ts[native].clear();assert frozen(api,b,prov,NUMERIC_PROFILE)==scope;checks.append(f'captured_immutable_inputs:{bucket}/{year}')
  for field,value in [('namespace',1),('namespace',999),('native_id',1),('origin','ARTIFICIAL_NATIVE_SHAPE'),('profile','OTHER'),('status','OTHER'),('coverage_start','1997-12-31'),('calendar_start',ctx.first[native]),('input_complete_sha256','a'*64),('native_index_sha256','a'*64),('qualification_target_sha256','a'*64),('verified_frame_set_sha256','a'*64),('source_role_audit_sha256','a'*64),('source_input_acceptance_sha256','a'*64),('first_common_physical_identity','OTHER'),('earliest_observed_date',None),('seed_boundary_is_ipo',True),('earlier_history_scope','IPO_COMPLETE'),('reference','OTHER')]:reject(f'{bucket}/{year}:boundary:{field}:{value}',lambda field=field,value=value:endpoint(api,replace(b,**{field:value}),prov,NUMERIC_PROFILE))
  reject(f'{bucket}/{year}:untyped_boundary',lambda:endpoint(api,SimpleNamespace(**b.__dict__),prov,NUMERIC_PROFILE))
  reject(f'{bucket}/{year}:numeric_profile',lambda:endpoint(api,b,prov,'OTHER'))
  reject(f'{bucket}/{year}:API_origin',lambda:endpoint(SimpleNamespace(origin='ARTIFICIAL_NATIVE_SHAPE'),b,prov,NUMERIC_PROFILE))
  for field in prov:reject(f'{bucket}/{year}:provenance:{field}',lambda field=field:endpoint(api,b,dict(prov,**{field:'OTHER'}),NUMERIC_PROFILE))
  reject(f'{bucket}/{year}:before_first_not_frozen_target',lambda:endpoint(api,boundary('2024-01-02'),prov,NUMERIC_PROFILE))
  rq=deepcopy(req);rq['ns2_input_profile']='OTHER';reject(f'{bucket}/{year}:wrong_input_profile',lambda:bind_scope(original,ctx,rq,targets))
  rq=deepcopy(req);rq['target_sha256']='a'*64;reject(f'{bucket}/{year}:wrong_target_request',lambda:bind_scope(original,ctx,rq,targets))
  rq=deepcopy(req);rq['production_profile']='OTHER';reject(f'{bucket}/{year}:wrong_numeric_request',lambda:bind_scope(original,ctx,rq,targets))
  # Both callsites are from the unchanged original annual code object and share MATCH.
  source=p.CANDIDATE/'SOURCE_PINS.json';annual_ref=p.doc(source)['annual'];tree=ast.parse(p.checked(annual_ref).read_text());run=next(x for x in tree.body if isinstance(x,ast.FunctionDef)and x.name=='run');calls=[n for n in ast.walk(run)if isinstance(n,ast.Call)and ast.unparse(n.func)=='MATCH.candidate.endpoint_scope'];assert len(calls)==2
  assert fn.__code__ is source_annual.run.__code__;checks.append(f'two_original_callsites_same_private_factory:{bucket}/{year}')
  # Seed emit builds intrinsic identity without any hidden namespace1 constant.
  num=p.GOAL.parent/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1';recursive=p.load(num/'B_递归77共享上下文_v28/component.py','_scope_test_original_emit');records=p.doc(num/'B_递归77共享上下文_v28/bindings.json')['records'];rec=records['TALIB::EMA']
  fake=SimpleNamespace(p=f'SHARADAR:{native}',x=dict(snapshot=scope.prepared_snapshot,calendar_id=scope.calendar_id),cal=[dict(date=ctx.first[native])],q=dict(index=0,period_id=ctx.first[native],signal_at='2025-01-02T21:00:01+00:00'),held=[],nulls=[],latest=None,refs={})
  row=recursive.emit(rec,fake,0,None,'KNOWN_NULL',rec['outputs'][0]);before=deepcopy(row['seed_identity']);assert before['security_id']==f'SHARADAR:{native}'and before['snapshot']==scope.prepared_snapshot and not any('namespace'in k for k in before)
  private=p.load(p.CANDIDATE/'private.py','_scope_seed_private');private.tag_rows([row],ctx,native);assert row['seed_identity']==before and row['namespace2_seed_identity_binding']['namespace']==2;checks.append(f'intrinsic_seed_not_hidden_ns1_or_rewritten:{bucket}/{year}')
  def namespace_fields(x):
   if isinstance(x,dict):
    for k,v in x.items():
     if 'namespace'in k.lower():yield k,v
     yield from namespace_fields(v)
   elif isinstance(x,list):
    for v in x:yield from namespace_fields(v)
  for rec in records.values():
   for component in rec['outputs']:
    value=recursive.emit(rec,fake,0,None,'KNOWN_NULL',component);assert not list(namespace_fields(value['seed_identity']))
    assert value['seed_identity']['snapshot']==scope.prepared_snapshot and value['seed_identity']['security_id']==f'SHARADAR:{native}'
  checks.append(f'all77_intrinsic_seed_metadata_no_hidden_ns1:{bucket}/{year}')

print(json.dumps(dict(status='STRICT_SCOPE_FACTORY_METADATA_MATRIX_PASSED',count=len(checks),checks=checks,factor_calls=0,quote_payload_reads=0,formal_credit=0)))
