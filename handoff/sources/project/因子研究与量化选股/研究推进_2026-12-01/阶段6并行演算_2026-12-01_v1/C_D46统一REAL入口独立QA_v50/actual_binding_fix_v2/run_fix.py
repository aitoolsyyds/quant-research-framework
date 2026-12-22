"""Current D46 snapshot QA: mock-adapter protocol vs actual original public family calls.
No D46 writes, paid input reader, result-query oracle, labels or effectiveness calls.
"""
from pathlib import Path
from copy import deepcopy
from fractions import Fraction
from decimal import Decimal
from collections import Counter
import argparse,hashlib,json,sys,os,time,resource,importlib,traceback
sys.dont_write_bytecode=True
H=Path(__file__).resolve().parent;N=H.parents[1];D=N/'D_REAL统一计算入口_v46'
parser=argparse.ArgumentParser();parser.add_argument('phase',choices=['protocol','families']);args=parser.parse_args();OUT=H/(args.phase+'_run1');OUT.mkdir(exist_ok=False)
start=time.time();pins={};pinIO=[];findings=[];checks=[]
CAP=8*1024**2
PIN_BUFFERS={}

def save(name,obj):
 b=(json.dumps(obj,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n').encode();(OUT/name).write_bytes(b)
def pin(path,basis):
 path=Path(path).resolve();b=path.read_bytes();pinIO.append(dict(path=str(path),bytes=len(b),basis=basis));assert sum(r['bytes']for r in pinIO)<CAP
 PIN_BUFFERS[str(path)]=b
 r=dict(path=str(path),bytes=len(b),sha256=hashlib.sha256(b).hexdigest(),mtime_ns=path.stat().st_mtime_ns,basis=basis)
 if str(path)not in pins:pins[str(path)]=r
 return b,r
# All local implementation/catalog/declared upstream pins bound before import/call.
local=[p for p in D.glob('*.py')]+[D/n for n in ['catalog.json','upstream_pins.json','native_catalog_evidence.json','native_project_binding_correction.json']]
for p in local:pin(p,'PRE_IMPORT_D46_LOCAL')
manifest_bytes,manifest_pin=pin(D/'delivery_manifest.json','PRE_FROZEN_MANIFEST');assert manifest_pin['sha256']=='aa885e2df4cec897113bc3643e7ccf1a4e99088c1394c7434f98b5ffcf59f818'
assert pins[str(D/'dispatcher.py')]['sha256']=='88159f7336de80d76df6eee3989c7edb4e4e9b2ed51ad9776256a831e9b66858'
up=json.loads(PIN_BUFFERS[str(D/'upstream_pins.json')])
for r in [up['D45_manifest']]+list(up['direct_code_pins'].values()):
 b,r0=pin(r['path'],'PRE_CALL_DECLARED_UPSTREAM');assert len(b)==r['bytes']and hashlib.sha256(b).hexdigest()==r['sha256']
save('pre_pins.json',list(pins.values()));save('budget.json',dict(prospective_fix_phase=True,old_phases_reclassified=False,catalog_same_buffer_SHA_parse=True,code_metadata_cap=CAP,RSS_cap=1024**3,output_cap=32*1024**2,threads=2,phase=args.phase,paid_input_cap=0,old_real_result_body_cap=0,pre_bytes=sum(r['bytes']for r in pinIO),post_policy='Hashlocal+actualpubliccache once after; drift marks affectedphase, not mixedPASS.'))
print('START',args.phase,os.getpid(),flush=True)
sys.path.insert(0,str(D));api=importlib.import_module('dispatcher');support=importlib.import_module('support');adapters=importlib.import_module('family_adapters')
# Record public dependency bytes at first compilation; unchanged frozen upstream can be reused.
original_public=support.public_bytes
actual_public_paths=set()
def observed_public(path):
 b=original_public(path);p=Path(path).resolve();actual_public_paths.add(str(p))
 if str(p)not in pins:pins[str(p)]=dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest(),mtime_ns=p.stat().st_mtime_ns,basis='FIRST_PUBLIC_BYTES_BEFORE_COMPONENT_COMPILE')
 return b
support.public_bytes=observed_public
catalog_buffer=PIN_BUFFERS[str(D/'catalog.json')]
original_catalog_reader=support.ORIG_TEXT
support.ORIG_TEXT=lambda path,*a,**kw: catalog_buffer.decode('utf-8') if Path(path).resolve()==(D/'catalog.json').resolve() else original_catalog_reader(path,*a,**kw)
CAT=support.catalog()
support.ORIG_TEXT=original_catalog_reader
RECS=CAT['records'];sets=CAT['sets'];read_started=True

def ck(name,ok,detail=None):
 checks.append(name)
 if not ok:findings.append(dict(check=name,detail=detail));print('DIFFERENCE',name,flush=True)
def kind(rec,c):
 k=rec['raw_kind_contract'];k=k.get(c)if isinstance(k,dict)else k
 if isinstance(k,list):k=k[rec['components'].index(c)]
 return {'float':'float64','decimal':'decimal80_text'}.get(k,k)
def make_scope(batches,origin='ARTIFICIAL_SYNTHETIC'):
 payloads={bid:dict(data_origin=origin,synthetic_test_only=True,value=16,batch=bid)for bid in batches};headers={}
 for bid in batches:
  ids=['SHARADAR:90001','SHARADAR:90002']
  ref='PUBLIC_REFERENCE3_NOT_REAL'
  if origin=='REAL':ids=CAT['real_scope_bindings'][bid]['output_ids'];ref=CAT['real_scope_bindings'][bid]['reference_manifest']
  headers[bid]=api.header(bid,ids,origin=origin,input_hash=support.digest(payloads[bid]),reference_manifest=ref)
  if origin=='REAL':headers[bid]['output_ids_by_source']=deepcopy(CAT['real_scope_bindings'][bid]['output_ids_by_source'])
 return api.scope(headers,origin),payloads
class Factory:
 def __init__(self,m,payloads):self.m=m;self.payloads=payloads;self.prepares=Counter();self.objects={}
 def describe(self,bid):return self.m['contexts'][bid]
 def fingerprint(self,bid):return support.digest(self.payloads[bid])
 def prepared_fingerprint(self,bid,o):return support.digest(o['_d46_prepared_payload'])
 def prepare(self,bid):
  self.prepares[bid]+=1;o=dict(batch=bid,_d46_input_origin=self.m['origin'],_d46_prepared_payload=self.payloads[bid]);self.objects[bid]=o;return o
mock_calls=[];mock_mode='normal'
def mock_calculate(bid,q,o,m):
 mock_calls.append(dict(batch=bid,source=q['source_id'],object_id=id(o)));rec=RECS[q['source_id']];rows=[]
 if mock_mode=='missing_component':return []
 if mock_mode=='component_error':
  from types import ModuleType
  sys.modules['context']=ModuleType('C50_PUBLIC_EXCEPTION_ALIAS');sys.path.append('C50_PUBLIC_EXCEPTION_PATH');raise ValueError('C50_PUBLIC_COMPONENT_EXCEPTION')
 state={'PRICE265':'FINITE','MONTH56':'FINITE','REFERENCE5':'VALID','AGEFAM2':'FINITE_VENDOR_OBSERVED_MONTH_COUNT'if q['source_id'].endswith(':FirmAge')else'FINITE_PROJECT_MOMENTUM','DYNAMIC34':'VALID','FISCAL162':'FINITE','HISTORY2':'FINITE','BETA1':'FINITE_EXACT_ONE_REGRESSOR_WITH_INTERCEPT'}[bid]
 for sid in q['security_ids']:
  for i,c in enumerate(q['components']):
   k=kind(rec,c);n=o['_d46_prepared_payload']['value']+i;raw=n if k=='integer'else float(n/8)
   r=dict(source_id=q['source_id'],source_version=deepcopy(q['source_version']),project_version=q['project_version'],origin='ARTIFICIAL'if m['origin']=='ARTIFICIAL_SYNTHETIC'else'REAL',test_only=m['origin']!='REAL',security_id=sid,component_id=c,status=state,raw=raw,latest_input_available_at=q['signal_available_at'],period_id=q['score_period'])
   if k=='rational_exact':r.pop('raw');r['raw_exact']=str(Fraction(n,8))
   if k=='decimal80_text':r.pop('raw');r['raw_decimal80_text']=str(Decimal(n)/8)
   if mock_mode=='zero':
    for key in ['raw','raw_exact','raw_decimal80_text']:
     if key in r:r[key]=0 if key=='raw'else'0'
   if mock_mode in ['SOURCE_NULL','HELD']:r.update(status=mock_mode,raw=None);r.pop('raw_exact',None);r.pop('raw_decimal80_text',None)
   if mock_mode=='unknown_state':r['status']='FINITE_UNKNOWN_PLUGIN'
   if mock_mode=='missing_clock':r.pop('latest_input_available_at')
   if mock_mode.startswith('bad_')or mock_mode.startswith('bypass_'):
    f=mock_mode.split('_',1)[1];r[f]='WRONG_NATIVE_METADATA'
    if mock_mode.startswith('bypass_'):r['_d46_metadata_only_rejection']=True
   if mock_mode=='control_only':r['_d46_metadata_only_rejection']=True
   if mock_mode=='control_false':r['_d46_metadata_only_rejection']=False
   rows.append(r)
 return rows

def keyset(rows):return {(r['source_id'],r['component_id'],r['security_id'],r['period_id'],r['parameter_hash'],r['context_manifest_hash'])for r in rows}
def aliases():return {k:sys.modules.get(k)for k in set(support.ALIASES)|{'calculator','operators','public_smoke','more_public_fixtures'}}
try:
 if args.phase=='protocol':
  original_calculate=adapters.calculate;adapters.calculate=mock_calculate
  m,payloads=make_scope(list(CAT['batches']));qs=[api.request(s,m,'C50:'+s)for s in RECS];before=aliases();path_before=sys.path[:];factory=Factory(m,payloads);rows,receipt=api.calculate_real(qs,factory,m)
  ck('exact527_skip6_components',len(RECS)==527 and set(RECS).isdisjoint(sets['skip6'])and len(sets['skip6'])==6)
  ck('all527_mock_delegate',len(mock_calls)==527 and receipt['component_calls']==527)
  ck('factory8_once',dict(factory.prepares)=={b:1 for b in CAT['batches']})
  expected=sum(len(q['security_ids'])*len(q['components'])for q in qs);ck('full_component_keys',len(rows)==len(keyset(rows))==expected)
  ck('normal_module_isolation',aliases()==before and sys.path==path_before)
  ck('all_mock_finite',all(r['state']=='FINITE'for r in rows),Counter(r['state']for r in rows))
  ck('fraction_and_decimal_wire',all(isinstance(r['raw_value'],Fraction)for r in rows if r['raw_kind']=='rational_exact')and all(isinstance(r['raw_value'],Decimal)for r in rows if r['raw_kind']=='decimal80_text'))
  save('all527_protocol_summary.json',dict(rows=len(rows),source_calls=527,components=sum(len(q['components'])for q in qs),receipt=receipt,native_calls=mock_calls,evidence='MOCK_ADAPTER_PROTOCOL_NOT_FAMILY_MATH'))
  # Different legitimate synthetic input with corresponding new hashes/manifests.
  m2,p2=make_scope(list(CAT['batches']))
  for bid in p2:p2[bid]['value']=24;m2['contexts'][bid]=api.header(bid,['SHARADAR:90001','SHARADAR:90002'],origin='ARTIFICIAL_SYNTHETIC',input_hash=support.digest(p2[bid]),reference_manifest='PUBLIC_REFERENCE3_NOT_REAL')
  qs2=[api.request(s,m2,'C50B:'+s)for s in RECS];brows,_=api.calculate_real(qs2,Factory(m2,p2),m2);ck('new_input_changes_raw_not_query',any(a['raw_value']!=b['raw_value']for a,b in zip(rows,brows)))
  source='TALIB::SMA';single=api.request(source,m);baseline=deepcopy(single)
  for f,val in [('source_id','UNKNOWN:SOURCE'),('source_version','WRONG'),('project_version','WRONG'),('parameters',{'unapproved':1}),('components',['UNKNOWN_COMPONENT']),('signal_available_at','2020-12-31T21:00:00+00:00'),('context_id','UNKNOWN')]:
   q=deepcopy(baseline);q[f]=val;fac=Factory(m,payloads)
   try:r,rr=api.calculate_real([q],fac,m);refused=all(x['state']in ['HELD','REJECTED']for x in r)
   except (ValueError,TypeError,KeyError):refused=True
   ck('reject_request_'+f,refused and not fac.prepares)
  for skipped in sets['skip6']:
   try:api.request(skipped,m);ok=False
   except ValueError:ok=True
   ck('skip6_rejected:'+skipped,ok)
  # REAL header metadata-only negatives: no REAL values or actual factories called.
  real,p=make_scope(['MONTH56'],'REAL');s='OSAP:2026.10:Mom12m'
  good=api.request(s,real);api.validate_context(good,RECS[s],real['contexts']['MONTH56'],real);ck('valid_REAL_metadata_baseline',True)
  long_source=next(source for source,ids in CAT['real_scope_bindings']['MONTH56']['output_ids_by_source'].items() if set(ids)!=set(CAT['real_scope_bindings']['MONTH56']['output_ids']))
  good_long=api.request(long_source,real);api.validate_context(good_long,RECS[long_source],real['contexts']['MONTH56'],real);ck('valid_approved_longID_metadata',True)
  for f,val in [('output_ids',['SHARADAR:90001']),('output_ids_by_source',{long_source:['SHARADAR:90001']}),('reference_manifest','WRONG_REFERENCE'),('input_manifest_hash','WRONG_INPUT'),('unit_policy_id','WRONG_UNIT')]:
   changed=deepcopy(real);changed['contexts']['MONTH56'][f]=val;q=api.request(long_source if f=='output_ids_by_source' else s,changed);fac=Factory(changed,p)
   try:r,_=api.calculate_real([q],fac,changed);ok=all(x['state']in ['HELD','REJECTED']for x in r)
   except (ValueError,TypeError,KeyError):ok=True
   ck('reject_REAL_header_'+f,ok and not fac.prepares)
  samples=[]
  for mode in ['zero','SOURCE_NULL','HELD','unknown_state','missing_clock','bad_source_id','bad_source_version','bad_project_version','bad_origin','bypass_source_id','bypass_project_version','bypass_origin','control_only','control_false','missing_component','component_error']:
   mock_mode=mode;before_aliases=aliases();before_path=sys.path[:];r,_=api.calculate_real([single],Factory(m,payloads),m);ck('isolation:'+mode,aliases()==before_aliases and sys.path==before_path)
   if mode=='zero':ok=all(x['state']=='FINITE'and x['raw_value']==0 for x in r)
   elif mode in ['SOURCE_NULL','HELD']:ok=all(x['state']==mode and x['raw_value']is None for x in r)
   elif mode in ['missing_component','component_error']:ok=all(x['state']=='HELD'and x['raw_value']is None for x in r)
   else:ok=all(x['state']in ['HELD','REJECTED']and x['raw_value']is None for x in r)
   ck('native_boundary_'+mode,ok,r);samples.append(dict(mode=mode,rows=r))
  for state,raw in [('HELD',None),('REJECTED',None),('FINITE',2.0)]:
   native=dict(security_id=single['security_ids'][0],status=state,raw=raw)
   try:
    z=api.normalize(single,RECS[source],native,m,m['contexts']['PRICE265'],single['components'][0],_dispatcher_rejection=True);okay=z['state']in ['HELD','REJECTED'] and z['raw_value']is None
   except (ValueError,TypeError):okay=state=='FINITE'
   ck('trusted_internal_refusal:'+state,okay)
  save('native_boundary_cases.json',samples);adapters.calculate=original_calculate
 else:
  smoke=importlib.import_module('public_smoke');summary=[];original_calculate=adapters.calculate;actual_calls=[]
  def spy(bid,q,o,m):actual_calls.append(dict(batch=bid,source_id=q['source_id']));return original_calculate(bid,q,o,m)
  adapters.calculate=spy
  for bid in smoke.BUILDERS:
   before=aliases();path_before=sys.path[:];z=smoke.run(bid);ck('actual_original_family:'+bid,z['status']=='PASS_ACTUAL_PUBLIC_COMPONENT_PATH'and z['finite_rows']>0);ck('actual_once_prepare:'+bid,z['prepare_calls']=={bid:1});ck('module_isolation:'+bid,aliases()==before and sys.path==path_before)
   # Save types without forcing Fraction/Decimal to strings in the actual returned wire.
   typed=[dict(source=r['source_id'],component=r['component_id'],security=r['security_id'],raw_kind=r['raw_kind'],python_type=type(r['raw_value']).__name__)for r in z['rows']]
   (OUT/(bid+'.json')).write_text(support.canonical(dict(result=z,wire_types=typed))+'\n');summary.append(dict(batch=bid,rows=len(z['rows']),source_calls=z['source_calls'],finite=z['finite_rows']));print('ACTUAL_FAMILY_COMPLETE',bid,flush=True)
  adapters.calculate=original_calculate;save('actual_family_summary.json',dict(stages=summary,delegations=actual_calls,D46_actual_family_calls=len(actual_calls),evidence='PUBLIC_GENERATED_INPUTS_EXISTING_NATIVE_COMPONENTS_NOT_REAL_DATA'))
 # Version consistency: local+declared upstream prebound; transitive immutable publicfiles pin atfirstuse beforecompile.
 post=[];drift=[]
 for path,r in list(pins.items()):
  b=Path(path).read_bytes();pinIO.append(dict(path=path,bytes=len(b),basis='POST_EXECUTION'));sha=hashlib.sha256(b).hexdigest();post.append(dict(path=path,bytes=len(b),sha256=sha))
  if(sha,len(b))!=(r['sha256'],r['bytes']):drift.append(dict(path=path,before=r,after=post[-1]))
 total=sum(r['bytes']for r in pinIO)+sum(r['bytes']for r in support.READS);ck('code_metadata64MiB',total<=CAP,total);ck('RSS1GiB',resource.getrusage(resource.RUSAGE_SELF).ru_maxrss<=1024**3);ck('output32MiB',sum(p.stat().st_size for p in OUT.rglob('*')if p.is_file())<=32*1024**2)
 save('post_pins.json',post);save('code_drift.json',drift);save('public_dependency_pins.json',list(pins.values()));save('IO.json',dict(explicit_pins=pinIO,runtime_public=support.READS,total_bytes=total,paid_body_reads=0,old_REAL_result_body_reads=0,limit='Workspacecode/catalog/pin IO; environment package imports not included. Initial shell source inspection not fullsyscall telemetry.'))
 result=dict(status='ISSUES'if findings or drift else'PASS_SCOPED_PUBLIC_BINDING',phase=args.phase,PID=os.getpid(),actualexit=2 if findings or drift else 0,elapsed=time.time()-start,RSS=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,checks=checks,differences=findings,drift=drift,public_bytes=total,paid_body_reads=0,effects=0,scope='Mock-adapter protocol ONLY'if args.phase=='protocol'else'Actual original8familypubliccalls, selectedsources only, notall527nativeorREAL')
 save('result.json',result);print('COMPLETE',args.phase,len(findings),'drift',len(drift),flush=True)
 if findings or drift:raise SystemExit(2)
except BaseException:
 save('failure.json',dict(PID=os.getpid(),traceback=traceback.format_exc()));print(traceback.format_exc(),flush=True);raise
