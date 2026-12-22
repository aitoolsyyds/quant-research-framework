"""Eight exact split scopes; original math, checker and bounded native phases."""
from pathlib import Path
import ast,importlib.util,inspect,json,sys,hashlib,os,copy
from types import SimpleNamespace
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent
EXPECTED=GOAL/'technical_ns2_oracle_candidate_v2';CANDIDATE=GOAL/'technical_ns2_adapter_candidate_v1'
GENERIC=GOAL/'technical_generic_scope_execution_v2'
def need(ok,why):
 if not ok:raise ValueError(why)
def wire(x):return json.dumps(x,sort_keys=True,separators=(',',':'),ensure_ascii=False,allow_nan=False).encode()
def digest(x):return hashlib.sha256(wire(x)).hexdigest()
def pin(p):
 p=Path(p).resolve();b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def checked(r):need(pin(r['path'])==r,'PIN_DRIFT');return Path(r['path'])
def doc(p):return json.loads(Path(p).read_bytes())
def save(p,x):
 p=Path(p);p.parent.mkdir(parents=True,exist_ok=True)
 with p.open('xb')as f:f.write(wire(x)+b'\n')
 return pin(p)
def load(p,name):
 sp=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(sp);sys.modules[name]=m;sp.loader.exec_module(m);return m
def scope_path(bucket,year,mode):
 need(type(bucket)is int and bucket in[27,30]and year in['2024','2025']and mode in['ns1','ns2'],'ONLY_EIGHT_FROZEN_SPLIT_SCOPES')
 return HERE/'scopes'/f'bucket_{bucket}'/year/mode

def expected_binding(source):
 s=doc(source/'SCOPE_READY.json');t=doc(source/'TARGETS.json');p=doc(source/'PRESPECIFIED_READY.json');e=doc(source/'EXPECTED_READY.json')
 launch=doc(source/'native/scope/expected.launch.json');exit=doc(source/'native/scope/expected.exit.json');receipt=doc(source/'NAMESPACE_EXPECTED_RECEIPT.json')
 need(exit['source']=='OWN_SUBPROCESS_WAIT'and exit['native_exit']==0 and exit['reason']is None,'ACTUAL_EXPECTED_NATIVE_WAIT_ZERO')
 need(launch['pid']==exit['pid']==receipt['native_pid']and launch['identity']==exit['identity']and launch['argv'][-3:]==[str(source/'recover.py'),'expected','scope'],'EXPECTED_EXACT_PID_IDENTITY_ARGV')
 need(launch['rss_cap']==1<<30 and exit['peak_sampled_rss']<=1<<30,'EXPECTED_ONE_GIB')
 need(s['targets']==pin(source/'TARGETS.json')and s['prespecified']==e['prespecified']==pin(source/'PRESPECIFIED_READY.json'),'ORIGINAL_EXPECTED_METADATA_BINDING')
 need(t['target_sha256']==p['target_sha256']==e['target_sha256']==digest(t['targets']),'TARGET_SHA')
 cases=e['expected_rows']+e['stc_expected_rows'];need(len(cases)==len({tuple(x['key'])for x in cases})==p['sample_cases']==receipt['numeric_case_denominator'],'EXACT_FIXED_SAMPLE_DENOMINATOR')
 wanted={(x['day'],f"SHARADAR:{x['native']}",sid,c)for x in p['samples']for sid,c in p['catalog_components']if sid in x['source_ids']}
 need({tuple(x['key'])for x in cases}==wanted,'NO_RESELECTED_SAMPLE')
 need(e['before_production']is True and e['effects']is False and e['all_keys_independent_arithmetic']is False,'EXPECTED_ONLY_NOT_PRODUCTION')
 for ref in [e['ordered_dependencies'],e['read_ledger']]:checked(ref)
 for name in ['EXPECTED_RELEASE.json']:
  for ref in doc(source/name)['pins']:
   if Path(ref['path']).suffix not in['.parquet','.npz','.npy']:checked(ref)
 return s,t,p,e

def prepare(bucket,year,mode):
 own=scope_path(bucket,year,mode);need(not own.exists(),'FRESH_PREPARE_ONLY');source=EXPECTED/'scopes'/f'bucket_{bucket}'/year/mode
 s,t,p,e=expected_binding(source);own.mkdir(parents=True)
 # Byte-exact copies preserve original oracle/prespecified source pointers.
 for name in ['SCOPE_READY.json','TARGETS.json','PRESPECIFIED_READY.json','EXPECTED_READY.json']:(own/name).write_bytes((source/name).read_bytes())
 refs=[pin(source/name)for name in ['SCOPE_READY.json','TARGETS.json','PRESPECIFIED_READY.json','EXPECTED_READY.json','NAMESPACE_EXPECTED_RECEIPT.json','EXPECTED_RELEASE.json','native/scope/expected.launch.json','native/scope/expected.exit.json']]
 refs += [e['ordered_dependencies'],e['read_ledger'],pin(GENERIC/'generic.py'),pin(GENERIC/'run.py'),pin(GENERIC/'recover.py')]
 refs += doc(source/'EXPECTED_RELEASE.json')['pins']
 refs += list(doc(CANDIDATE/'RELEASE.json')['pins'].values())+[pin(CANDIDATE/'RELEASE.json'),pin(CANDIDATE/'ROOT_PROFILE_ADOPTION.json')]
 refs += [pin(x)for x in HERE.glob('*.py')]
 save(own/'PRODUCTION_RELEASE.json',dict(status='PREPARED_NOT_PRODUCTION_PASSED',pins=refs,source_expected=str(source),namespace=mode,formal_increment=0,effects=False))
 requests=[];first_request=None;adapter=binding(own,metadata_only=True)
 for key,days in sorted(t['targets'].items(),key=lambda x:int(x[0])):
  native=int(key)
  # Request assembly loads no runtime/engine or quote payload.
  if mode=='ns2'or first_request is None:
   annual,entry,book,base,req,spec,oracle,targets=adapter.basis(native);first_request=copy.deepcopy(req)
  else:
   req=copy.deepcopy(first_request);req.update(component_keys=316*len(days),task_id=f'tech265.{bucket}.{year}.{native}',target_sha256=digest({str(native):days}))
  save(own/'requests'/f'{native}.json',req);requests.append(dict(native=native,keys=316*len(days),blocks=(len(days)+3)//4,maximum_native_segments=(((len(days)+3)//4)+11)//12,request=pin(own/'requests'/f'{native}.json')))
 save(own/'QUEUE.json',dict(jobs=requests,keys=sum(x['keys']for x in requests),sample_cases=p['sample_cases'],source_expected=str(source),formal_increment=0,effects=False))
 write_stub(own)
 return dict(scope=str(own),natives=len(requests),keys=sum(x['keys']for x in requests),namespace=mode,production_calls=0)

def factory(original,book,ctx,req,targets):
 # Exact adopted factory closure, original annual code object; no mathematical clone.
 private=load(CANDIDATE/'private.py','_production_ns2_private')
 original.Book=book
 run=private.bind_annual(original,original.PRODUCER,ctx)
 closure=inspect.getclosurevars(run).nonlocals
 need(set(closure)=={'context','fn'},'ADOPTED_FACTORY_CLOSURE_CONTRACT')
 fn=closure['fn'];need(fn.__code__ is original.run.__code__ and fn.__globals__['Book']is book,'ORIGINAL_ANNUAL_CODE_WIREBOOK')
 from scope_factory import bind_scope
 candidate=fn.__globals__['MATCH'].candidate
 endpoint=bind_scope(candidate,ctx,req,targets)
 match=fn.__globals__['MATCH'];facade=SimpleNamespace(**vars(match));facade.candidate=SimpleNamespace(**vars(candidate));facade.candidate.endpoint_scope=endpoint
 need(facade.candidate.Scope is candidate.Scope and facade.candidate.using_reuse is candidate.using_reuse and facade.candidate.Reuse is candidate.Reuse,'ORIGINAL_SCOPE_REUSE_CLASSES_AND_CODE')
 fn.__globals__['MATCH']=facade
 producer=fn.__globals__['PRODUCER']
 return SimpleNamespace(run=run,Book=book),producer.frozen_base()

def binding(own,metadata_only=False):
 own=Path(own);s=doc(own/'SCOPE_READY.json');mode=s['mode'];need(own==scope_path(s['bucket'],s['year'],mode),'EXACT_OWNER')
 g=load(GENERIC/'generic.py','_production_original_generic');m=g.bound('adapter',own)
 if metadata_only:
  def metadata_verify():
   release=doc(own/'PRODUCTION_RELEASE.json')
   for ref in release['pins']:
    if Path(ref['path']).suffix not in['.parquet','.npz','.npy']:checked(ref)
   return release
  m.verify=metadata_verify
 if mode=='ns1':
  original_basis=m.basis
  def ns1_basis(native):
   result=original_basis(native)
   if not metadata_only:need(result[4]==doc(own/'requests'/f'{native}.json'),'FROZEN_NS1_ACTUAL_REQUEST')
   return result
  m.basis=ns1_basis
  return m
 sys.path.insert(0,str(CANDIDATE));context=load(CANDIDATE/'context.py','context');ctx=context.Context.real();ctx.adopt(context.pin(CANDIDATE/'ROOT_PROFILE_ADOPTION.json'))
 original=m.basis
 # Existing scope has adopted source acceptance rather than a misleading D74 INPUT_COMPLETE.
 old="complete,=[r for r in scope['input_controls'] if Path(r['path']).name=='INPUT_COMPLETE.json']"
 # inspect uses original source linecache; generic compiled code has synthetic filename.
 raw=(g.SOURCE/'adapter.py').read_text();node=next(x for x in ast.parse(raw).body if isinstance(x,ast.FunctionDef)and x.name=='basis');code=ast.get_source_segment(raw,node)
 changes=[('native%64==44','native%64==BUCKET'),("year='2012',bucket=44","year=YEAR,bucket=BUCKET"),("task_id=f'tech265.44.2012.{native}'","task_id=f'tech265.{BUCKET}.{YEAR}.{native}'"),("snapshot='B54_REAL_D74_C89_2012_44_GOAL_V1'","snapshot=f'B54_REAL_NS2_ADOPTED_{BUCKET}_{YEAR}'"),(old,"complete=scope['ns2_source_acceptance']")]
 for a,b in changes:need(code.count(a)==1,'BASIS_EXACT_SITE');code=code.replace(a,b)
 ns=vars(m).copy();exec(compile(code,str(g.SOURCE/'adapter.py')+':ns2_exact_request','exec'),ns);base_basis=ns['basis']
 def basis(native):
  annual,entry,book,base,req,spec,oracle,targets=base_basis(native)
  need(set(targets)=={native}and native in context.ALLOWED,'EXACT_NS2_TARGET_ONLY')
  need(all(req['calendar'][k]==ctx.calendars[native][k]for k in['bytes','sha256']),'ORACLE_PRODUCTION_CALENDAR_BYTE_IDENTITY')
  req['calendar']=ctx.calendars[native]
  manifest=dict(profile=context.PROFILE,native=native,source_role_input=ctx.acceptance_ref,source_role_audit_sha256=ctx.source_role_sha,profile_adoption=ctx.adoption,parts=req['parts'],native_index=req['native_index'],calendar=req['calendar'],target_sha256=req['target_sha256'])
  path=own/'manifests'/f'{native}.json'
  if path.exists():need(doc(path)==manifest,'MANIFEST_DRIFT')
  else:save(path,manifest)
  req.update(ns2_native=native,ns2_input_profile=context.PROFILE,source_role_input=ctx.acceptance_ref,profile_adoption=ctx.adoption,ns2_input_manifest=pin(path),input_manifest_sha256=pin(path)['sha256'])
  ctx.validate_request(req)
  if not metadata_only:need(req==doc(own/'requests'/f'{native}.json'),'FROZEN_NS2_ACTUAL_REQUEST')
  annual,base=factory(annual,book,ctx,req,targets)
  return annual,entry,book,base,req,spec,oracle,targets
 m.basis=basis
 def qa(row):
  need(row['source_namespace_id']==2 and row['input_namespace_profile']==context.PROFILE and row['source_role_audit_sha256']==ctx.source_role_sha and row['source_input_acceptance_sha256']==ctx.acceptance_ref['sha256'],'ALL_OUTPUT_NS2_ROLE_PROFILE')
  if row.get('seed_identity')is not None:
   b=row['namespace2_seed_identity_binding'];need(digest(b)==row['namespace2_seed_identity_binding_sha256']and b==dict(namespace=2,native=int(row['security_id'].split(':')[1]),profile=context.PROFILE,intrinsic_seed_identity_sha256=row['seed_identity_sha256'],source_role_audit_sha256=ctx.source_role_sha,source_input_acceptance_sha256=ctx.acceptance_ref['sha256']),'ALL_RECURSIVE_SEED_NS2_BINDING')
 m.check=lambda native,allow_empty=False:check(m,native,qa,allow_empty)
 return m

def check(m,native,qa,allow_empty):
 annual,entry,book,base,req,spec,oracle,targets=m.basis(native);out=m.HERE/'runs'/str(native)
 wanted=sum(r['key'][1]==f'SHARADAR:{native}'and r['key'][0]in targets[native]for r in oracle['expected_rows']+oracle['stc_expected_rows']);need(wanted>0 or allow_empty,'FROZEN_SAMPLES_REQUIRED')
 raw=Path(entry.__file__).read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef)and n.name=='check_product');code=ast.get_source_segment(raw,node)
 a='    wanted=16 if len(targets)==1 else 56';need(code.count(a)==1,'ORIGINAL_COUNT_SITE');code=code.replace(a,'    wanted=EXPECTED_FROZEN_SUBSET_COUNT')
 a="                k=tuple(row[x] for x in PRODUCER.KEY)"
 # Original full visitor gets an additional namespace/evidence assertion, no existing assertion removed.
 need(code.count(a)==1,'ORIGINAL_VISITOR_SITE');code=code.replace(a,'                NS2_ROW_QA(row)\n'+a)
 checker=load(m.PIPE/'validation/price265_2010_44/stc_supplement/stc_reference.py','_production_original_stc')
 ns=vars(entry)|dict(Book=book,EXPECTED_FROZEN_SUBSET_COUNT=wanted,NS2_ROW_QA=qa);exec(compile(code,str(entry.__file__)+':ns2_extra_metadata_qa','exec'),ns)
 counts=ns['check_product'](base,req,spec,oracle,oracle['stc_expected_rows'],checker,targets,out)
 receipt=dict(status=f"{req['year']}_BUCKET{req['bucket']}_SINGLE_NATIVE_STRUCTURE_AND_FROZEN_SAMPLES_PASSED",native=native,counts=counts,ready=pin(out/'READY.json'),expected=pin(m.HERE/'EXPECTED_READY.json'),checker_source=pin(entry.__file__),namespace_qa='ALL_ROWS_NS2_ROLE_AND_OUTER_SEED_BINDING',all_keys_independent_arithmetic=False,full_history_complete=False,efficacy_authorized=False,effects=False)
 save(m.HERE/f'CHECK_{native}.json',receipt);return receipt

def write_stub(own):
 ref=pin(HERE/'recover.py');(own/'recover.py').write_text("from pathlib import Path\nimport sys,hashlib,importlib.util\nr="+repr(ref)+"\np=Path(r['path']);assert hashlib.sha256(p.read_bytes()).hexdigest()==r['sha256']\nsys.path.insert(0,str(p.parent))\nimport recover\nrecover.main(Path(__file__).resolve().parent)\n")
