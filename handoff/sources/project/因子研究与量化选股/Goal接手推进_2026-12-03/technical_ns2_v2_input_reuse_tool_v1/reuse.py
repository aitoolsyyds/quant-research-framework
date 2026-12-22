"""Bounded exact input reuse, never factor blocks. check is read-only; adopt is explicit."""
from pathlib import Path
import sys,json,hashlib,importlib.util,shutil,os,uuid,fcntl
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent;V2=GOAL/'technical_ns2_production_candidate_v2';V3=GOAL/'technical_ns2_production_candidate_v3';CAND=GOAL/'technical_ns2_adapter_candidate_v1';NATIVE=641563
OWN2=V2/'scopes/bucket_27/2024/ns2';OWN3=V3/'scopes/bucket_27/2024/ns2';SOURCE=OWN2/'runs/641563/641563';DEST=OWN3/'runs/641563/641563'
MEMBERS=('window.parquet','window_manifest.json','NS2_SOURCE_IDENTITY.json','NS2_CHECKPOINT_COMMIT.json','BOUNDARY.json')
def need(ok,why):
 if not ok:raise ValueError(why)
def doc(p):return json.loads(Path(p).read_bytes())
def pin(p):
 p=Path(p);need(not p.is_symlink(),'NO_SYMLINK_MEMBER');p=p.resolve();b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def checked(ref):need(pin(ref['path'])==ref,'IMMUTABLE_PIN_DRIFT');return Path(ref['path'])
def digest(x):return hashlib.sha256(json.dumps(x,sort_keys=True,separators=(',',':'),ensure_ascii=False,allow_nan=False).encode()).hexdigest()
def save(p,x):
 with Path(p).open('x')as f:json.dump(x,f,ensure_ascii=False,indent=2)
 return pin(p)
def load(p,name):
 sp=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(sp);sys.modules[name]=m;sp.loader.exec_module(m);return m
def request_pair():
 for root in[V2,V3]:
  for ref in doc(root/'RELEASE.json')['pins']:checked(ref)
 req2=doc(OWN2/'requests/641563.json');req3=doc(OWN3/'requests/641563.json');a=req2.copy();b=req3.copy();a.pop('ns2_input_manifest');b.pop('ns2_input_manifest');need(a==b,'REQUEST_DIFF_ONLY_MANIFEST_PATH')
 r2=req2['ns2_input_manifest'];r3=req3['ns2_input_manifest'];need(all(r2[k]==r3[k]for k in['bytes','sha256'])and checked(r2).read_bytes()==checked(r3).read_bytes(),'BYTE_IDENTICAL_INPUT_MANIFEST')
 need(req2['input_manifest_sha256']==r2['sha256']==req3['input_manifest_sha256']and req2['ns2_native']==req3['ns2_native']==NATIVE,'EXACT_SAME_NS2_INPUT_IDENTITY')
 need((OWN2/'TARGETS.json').read_bytes()==(OWN3/'TARGETS.json').read_bytes(),'EXACT_TARGET_BYTES')
 return req2,req3

def checkpoint(ctx):
 refs=doc(CAND/'SOURCE_PINS.json');original=load(checked(refs['checkpoint']),'_reuse_original_checkpoint');wrapper=load(CAND/'checkpoint.py','_reuse_adopted_ns2_checkpoint');return wrapper.checkpoint(original,ctx)
def actual_context():
 sys.path.insert(0,str(CAND));c=load(CAND/'context.py','context');ctx=c.Context.real();ctx.adopt(c.pin(CAND/'ROOT_PROFILE_ADOPTION.json'));return c,ctx

def check():
 req2,req3=request_pair();c,ctx=actual_context();ctx.validate_request(req2);ctx.validate_request(req3)
 need(not any(SOURCE.glob('block_*'))and not(OWN2/'runs/641563/READY.json').exists(),'NO_FACTOR_BLOCKS_OR_FACTOR_READY')
 folder=SOURCE/'source_frame';need(set(p.name for p in folder.iterdir())==set(MEMBERS),'EXACT_INPUT_MEMBERS_NO_EXTRA_FILES')
 before=[pin(folder/name)for name in MEMBERS];manifest=doc(folder/'window_manifest.json');binding=manifest['binding'];target=doc(OWN3/'TARGETS.json')['targets'];ds=target[str(NATIVE)]
 expected=dict(schedule=req3['target_sha256'],input=req3['input_manifest_sha256'],mode='prepared_real',format='NATIVE_SHARED_COMPACT_V1',chunk_days=4,scope=[NATIVE],native=NATIVE,end=ds[-1]);need(binding==expected,'EXACT_NATIVE_CHECKPOINT_BINDING')
 need(manifest['parquet']=={k:before[0][k]for k in['bytes','sha256']},'ACTUAL_REHASHED_WINDOW_MATCHES_CHECKPOINT')
 # Original C94 verifies actual payload bytes, schema and row digests. Adopted
 # wrapper verifies relative member sidecars, full37 metadata and Context.qa.
 values,_=checkpoint(ctx).load(folder,binding);rows=values[NATIVE];need(set(values)=={NATIVE}and len(rows)==161,'EXACT_REAL_OWNED_PREFIX161')
 boundary=doc(folder/'BOUNDARY.json');b=c.NS2Boundary(**boundary['boundary']);idx=doc(checked(req3['native_index']));windows=[w for w in idx['observations'][str(NATIVE)]['windows']if w['day_start']<=ds[-1]]
 need(boundary['windows']==windows and b.verified_frame_set_sha256==c.digest(windows)and b.qualification_target_sha256==req3['target_sha256']and b.input_complete_sha256==ctx.acceptance_ref['sha256']and b.native_index_sha256==req3['native_index']['sha256'],'EXACT_OWNED_FRAME_SCOPE')
 # Check strict v3 factory against actual source-derived boundary, without annual run.
 sys.path.insert(0,str(V3));factory=load(V3/'scope_factory.py','_reuse_v3_factory');candidate=load(GOAL.parent/'本地自动流水线_2026-12-03/technical_adapter/incremental_recursive_candidate_v2/candidate.py','_reuse_original_candidate')
 f=factory.bind_scope(candidate,ctx,req3,{NATIVE:ds});prov=dict(origin='REAL',snapshot=req3['snapshot'],calendar_id='B54_REAL_CAL_'+req3['calendar']['sha256'],open_projection_sha=req3['native_index']['sha256'],base_supply_sha=req3['input_manifest_sha256'])
 from types import SimpleNamespace
 scope=f(SimpleNamespace(origin='REAL',mod=SimpleNamespace(digest=c.digest)),b,prov,factory.NUMERIC_PROFILE);need(scope.namespace==2,'STRICT_NS2_SCOPE')
 import pyarrow.parquet as pq
 coordinate=SOURCE/'coordinate_window.parquet';coordinate_ref=pin(coordinate);table=pq.read_table(coordinate,use_threads=False)
 need(table.column_names==['security_id','locator']and set(table['security_id'].to_pylist())=={f'SHARADAR:{NATIVE}'},'LOCATOR_ONLY_COORDINATE_SCHEMA')
 atoms=table['locator'].to_pylist();need(len(atoms)==len(set(atoms))and all(x.startswith('B54_REAL:NS2:')for x in atoms),'EXACT_NAMESPACE2_UNIQUE_COORDINATES')
 for x in atoms:
  if ':P:'in x or ':OPEN_CACHE_GAP:'in x:need(x.split(':')[3:5]==['2',str(NATIVE)],'COORDINATE_EIGHT_AXIS_NS2_NATIVE')
 need(before==[pin(folder/name)for name in MEMBERS],'SOURCE_UNCHANGED_AFTER_CHECK')
 return dict(status='REAL_INPUT_CHECKPOINT_AND_COORDINATE_VERIFIED_NOT_ADOPTED',source=str(SOURCE),destination=str(DEST),requests=[pin(OWN2/'requests/641563.json'),pin(OWN3/'requests/641563.json')],manifest_refs=[req2['ns2_input_manifest'],req3['ns2_input_manifest']],source_frame=before,coordinate=coordinate_ref,binding=binding,rows=len(rows),coordinate_atoms=len(atoms),v3_factory=pin(V3/'scope_factory.py'),source_factor_blocks=0,quote_payload_read_bytes=before[0]['bytes'],production_calls=0,formal_credit=0)

def copy_bundle(source,destination,refs):
 """Only allowlisted inputs. Tests use artificial fixtures; real adoption explicit."""
 source=Path(source);destination=Path(destination);need(not destination.exists(),'FRESH_DESTINATION_ONLY')
 need(set(refs)==set(MEMBERS)|{'coordinate_window.parquet'},'EXACT_REUSE_ALLOWLIST')
 # All source bytes verified before first destination mutation.
 for name,ref in refs.items():need(checked(ref)==source/('source_frame/'+name if name in MEMBERS else name),'EXACT_SOURCE_MEMBER_PATH')
 pending=destination.parent/('.input_reuse_pending_'+uuid.uuid4().hex);pending.mkdir(parents=True);(pending/'source_frame').mkdir()
 try:
  for name,ref in refs.items():
   target=pending/('source_frame/'+name if name in MEMBERS else name);shutil.copyfile(ref['path'],target);actual=pin(target);need(all(actual[k]==ref[k]for k in['bytes','sha256']),'COPIED_MEMBER_BYTES_SHA')
  # The wrapper's COMMIT refers only local names; relocation can be checked here
  # independently of source absolute paths. Caller then invokes original load.
  commit=doc(pending/'source_frame/NS2_CHECKPOINT_COMMIT.json')
  for k in['numeric_manifest','identity']:
   ref=commit[k];need(set(ref)=={'name','bytes','sha256'}and ref['name']in['window_manifest.json','NS2_SOURCE_IDENTITY.json'],'RELATIVE_SIDECAR_MEMBER_ONLY');actual=pin(pending/'source_frame'/ref['name']);need(all(actual[x]==ref[x]for x in['bytes','sha256']),'RELOCATED_SIDECAR_HASH')
  os.rename(pending,destination)
 except BaseException:
  # Keep failed pending evidence; never erase it to suggest adoption succeeded.
  raise
 return destination

def _adopt_locked():
 receipt=check();need(not DEST.exists(),'NO_EXISTING_NATIVE_OUTPUT_OVERWRITE');refs={Path(r['path']).name:r for r in receipt['source_frame']+[receipt['coordinate']]}
 DEST.parent.mkdir(parents=True,exist_ok=True);copy_bundle(SOURCE,DEST,refs)
 _,ctx=actual_context();checkpoint(ctx).load(DEST/'source_frame',receipt['binding'])
 need(not any(DEST.glob('block_*'))and not(DEST/'READY.json').exists(),'INPUT_ONLY_NO_FACTOR_BLOCKS')
 for ref in receipt['source_frame']+[receipt['coordinate']]:checked(ref)
 receipt.update(status='EXPLICIT_INPUT_REUSE_COPIED_AND_RELOCATED_CHECKPOINT_LOADED_NOT_PRODUCED',destination_members=[pin(DEST/('source_frame/'+n if n in MEMBERS else n))for n in refs]);save(OWN3/'ROOT_INPUT_REUSE_RECEIPT.json',receipt);return receipt
def adopt():
 for ref in doc(HERE/'RELEASE.json')['pins']:checked(ref)
 with(OWN2/'owner.lock').open('r')as source_lock,(OWN3/'owner.lock').open('a')as destination_lock:
  fcntl.flock(source_lock,fcntl.LOCK_SH|fcntl.LOCK_NB);fcntl.flock(destination_lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
  return _adopt_locked()
if __name__=='__main__':
 need(len(sys.argv)==2 and sys.argv[1]in['check','adopt'],'EXPLICIT_CHECK_OR_ADOPT');print(json.dumps(check()if sys.argv[1]=='check'else adopt()))
