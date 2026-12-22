"""C53: metadata correction proof, C51 own checkpoints only for old rows.
No mathematical kernels, original input or old original result reads.
"""
from pathlib import Path
import os,sys,json,gzip,hashlib,types,time,resource,traceback
from collections import Counter
from datetime import datetime,timezone
H=Path(__file__).resolve().parent;N=H.parent;C=N/'C_统一REAL结果对照_v51';A=N/'A_MONTH56真实输出说明更正_v53';MiB=1024**2
MANIFEST='21d70839cca6851d6c416de6c1d8ee059b69f8b9cb368a7d672b0b4602d51266'
PART='8da3e23b6ef8a6ac0fa40e6a4d6e28d800c34ca28e34db4d56fbc42b281c3164'
C51MANIFEST='fefada872e7dc01104f0c00f00a968f32218ff2e83574f0b0f4a84d51a7455d0'
def sha(b):return hashlib.sha256(b).hexdigest()
def main():
 started=time.monotonic();ledger=[];totals=Counter();exitcode=2;result={};buffers={}
 def read(path,domain,pin=None):
  path=Path(path).resolve()
  if str(path)in buffers:return buffers[str(path)]
  # This reader has no path to an old original result, only C-owned checkpoints/control.
  if domain=='own_checkpoint'and not path.is_relative_to(C/'actual_two_v2/verified_buffers'):raise ValueError('EXACT_C51_OWN_CHECKPOINT_SCOPE')
  if domain=='new_part'and path!=A/'MONTH56_metadata_corrected_00000.jsonl.gz':raise ValueError('EXACT_NEW_PART_SCOPE')
  if domain=='control'and path.suffix not in ('.json','.py'):raise ValueError('CONTROL_EXTENSION')
  s=path.stat();caps={'control':32*MiB,'new_part':16*MiB,'own_checkpoint':16*MiB}
  if totals[domain]+s.st_size>caps[domain]:raise ValueError('DOMAIN_CAP_BEFORE_READ')
  with path.open('rb')as f:b=f.read(s.st_size+1)
  totals[domain]+=len(b);end=path.stat();digest=sha(b);ledger.append({'path':str(path),'domain':domain,'bytes':len(b),'sha256':digest,'opens':1})
  if(s.st_size,s.st_mtime_ns)!=(end.st_size,end.st_mtime_ns):raise ValueError('READ_DRIFT')
  if pin and(len(b)!=pin['bytes']or digest!=pin['sha256']):raise ValueError('PIN_MISMATCH:'+path.name)
  buffers[str(path)]=b;return b
 def module(name,path,raw):
  m=types.ModuleType(name);m.__file__=str(path);exec(compile(raw,str(path),'exec'),m.__dict__);return m
 outputpath=N/'B_阶段6统一调用_v18/output_handling.py';output=module('c53_output',outputpath,read(outputpath,'control'));out=output.OutputRoot(H,16*MiB)
 def put(name,x):out.write_json(name,x)
 put('start.json',{'pid':os.getpid(),'command':sys.argv,'at':datetime.now(timezone.utc).isoformat(),'scope':'179 rows MONTH56 only; metadata correction, no math','old_original_read_cap':0})
 print(json.dumps({'stage':'START','pid':os.getpid()}),flush=True)
 try:
  mb=read(A/'delivery_manifest.json','control')
  if sha(mb)!=MANIFEST:raise ValueError('A53_FROZEN_MANIFEST_SHA')
  manifest=json.loads(mb);partpin=next(r for r in manifest['files']if r['relative_path']=='MONTH56_metadata_corrected_00000.jsonl.gz')
  if partpin['sha256']!=PART:raise ValueError('A53_PART_PIN')
  cbytes=read(C/'delivery_manifest.json','control')
  if sha(cbytes)!=C51MANIFEST:raise ValueError('C51_FROZEN_MANIFEST_SHA')
  cm=json.loads(cbytes);pins={r['path']:r for r in cm['files']}
  cp=C/'compare_only.py';core=module('c53_core',cp,read(cp,'control',pins[str(cp)]))
  def prior(index):
   path=C/'actual_two_v2/verified_buffers'/f'{index:04}.gz';b=gzip.decompress(read(path,'own_checkpoint',pins[str(path)]));return b
  originalledger=json.loads(read(C/'actual_two_v2/read_ledger.json','control',pins[str(C/'actual_two_v2/read_ledger.json')]))
  oldpartpin=originalledger['reads'][272];oldreferencepin=originalledger['reads'][274]
  if not oldpartpin['path'].endswith('/parts/MONTH56_00000.jsonl.gz')or not oldreferencepin['path'].endswith('/C_REAL月窗与市场56共享接入_v45/effective_outputs.json'):raise ValueError('CHECKPOINT_INDEX_SCOPE')
  originalpart=prior(273);oldraw=prior(275)
  for b,pin in [(originalpart,oldpartpin),(oldraw,oldreferencepin)]:
   if sha(b)!=pin['sha256']or len(b)!=pin['bytes']:raise ValueError('C51_VERIFIED_ORIGINAL_BYTES')
  if sha(originalpart)!=manifest['parent_part_sha256']:raise ValueError('A53_PARENT_IS_C51_ORIGINAL')
  originalrows=core.decode_part(originalpart,max_uncompressed=32*MiB)
  newraw=read(A/'MONTH56_metadata_corrected_00000.jsonl.gz','new_part',partpin);newrows=core.decode_part(newraw,max_uncompressed=32*MiB)
  reference=json.loads(oldraw)
  bindings=json.loads(read(C/'source_bindings.json','control',pins[str(C/'source_bindings.json')]))
  def rowkey(row):return(row['source_id'],row['security_id'],row.get('component_id','raw'),row.get('period_id','202012'))
  def index(rows):
   ans={}
   for row in rows:
    k=rowkey(row)
    if k in ans:raise ValueError('DUPLICATE_KEY')
    ans[k]=row
   return ans
  before,after=index(originalrows),index(newrows)
  if set(before)!=set(after)or len(before)!=179:raise ValueError('FULL179_KEYS_MISMATCH')
  # Compare raw wire objects too: this proves type tags, metadata and nested
  # evidence did not change beyond the two allowed top-level fields.
  originalwire=[json.loads(x)for x in gzip.decompress(originalpart).splitlines()]
  correctedwire=[json.loads(x)for x in gzip.decompress(newraw).splitlines()]
  wb,wa=index(originalwire),index(correctedwire);changed=Counter();violations=[]
  for key in wb:
   x,y=wb[key],wa[key]
   if set(x)!=set(y):violations.append({'key':key,'error':'FIELD_SET_CHANGE'})
   for field in set(x)|set(y):
    # Canonical JSON is safe on raw typed-wire dictionaries; no exact scalars downcast.
    if field not in x or field not in y or core.canonical(x.get(field))!=core.canonical(y.get(field)):
     changed[field]+=1
     if field!='unit_basis'and not(field=='project_version'and key[0]=='OSAP:2026.10:High52'):violations.append({'key':key,'field':field,'error':'UNAUTHORIZED_FIELD_CHANGE'})
  if dict(changed)!={'unit_basis':179,'project_version':3}:violations.append({'error':'EXACT_CHANGE_COUNTS','counts':dict(changed)})
  expected=[];actual=[];metadata_bindings=Counter()
  for row in reference:
   sid=row['source_id'];b=bindings[sid]
   if b['family']!='MONTH56':raise ValueError('REFERENCE_FAMILY')
   component=row.get('component_id')
   if component is None:
    if len(b['components'])!=1:raise ValueError('EXPLICIT_SINGLE_COMPONENT_BINDING_REQUIRED')
    component=b['components'][0]
   kind=b['kind'];kind=kind.get(component)if isinstance(kind,dict)else kind
   if isinstance(kind,list):kind=kind[b['components'].index(component)]
   kind={'float':'float64','decimal':'decimal80_text'}.get(kind,kind)
   bind=dict(b,source_id=sid,component_id=component,raw_kind=kind,period_id='202012',metadata_bound_fields=['component_id','raw_kind'],origin_bound_by_pin=True)
   if sid=='OSAP:2026.10:High52':
    if row['project_version']!=row['approved_math_project_version']:raise ValueError('HIGH52_EFFECTIVE_OVERLAY_MISMATCH')
    bind['project_version']=row['approved_math_project_version']
   normalized=core.project_old(row,'MONTH56',bind);expected.append(normalized);metadata_bindings.update(normalized.get('bound_fields',[]))
  for row in newrows:actual.append(core.normalize_new(row))
  answer=core.compare_rows(expected,actual)
  allowed_sources={sid for sid,b in bindings.items()if b['family']=='MONTH56'}
  if {r['source_id']for r in actual}!=allowed_sources or len(allowed_sources)!=56:violations.append({'error':'EXACT_56_SOURCE_SET'})
  for r in actual:
   b=bindings[r['source_id']]
   if r['security_id']not in b['scope_output_ids']or r['component_id']not in b['components']or r['period_id']!='202012'or r['parameters']!=b['parameters']:violations.append({'key':core.key(r),'error':'REGISTERED_SCOPE'})
  if answer['differences']:violations.extend(answer['differences'])
  exitcode=0 if not violations else 2
  put('full_comparison.json',answer);put('violations.json',violations)
  result={'status':'MATCH_EXACT_METADATA_ONLY_CORRECTION'if exitcode==0 else'ISSUES','rows':179,'sources':56,'changed_field_counts':dict(changed),'wire_all_other_fields_unchanged':not any(x.get('error')in ('UNAUTHORIZED_FIELD_CHANGE','FIELD_SET_CHANGE')for x in violations),'reference_comparison':answer['status'],'reference_differences':len(answer['differences']),'violations':len(violations),'states':dict(Counter(r['state']for r in actual)),'metadata_bound_fields':dict(metadata_bindings),'actual_math_calls':0,'original_old_result_reads':0,'market_input_reads':0,'new_part_sha256':PART,'parent_part_sha256':sha(originalpart),'manifest_sha256':MANIFEST,'prior_C51_issues_retained':True,'tolerance':'NONE; float hex/exact Fraction/Decimal equality','scope_limit':'This independently checks the metadata correction only; no whole-D47/efficacy acceptance'}
 except BaseException as e:
  put('failure.json',{'error':str(e),'type':type(e).__name__,'traceback':traceback.format_exc()});result={'status':'ISSUES','error':str(e)};exitcode=2
 finally:
  rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin'else 1024)
  result.update(pid=os.getpid(),native_exit=exitcode,elapsed_s=time.monotonic()-started,rss_peak_bytes=rss,read_bytes=dict(totals))
  if rss>1024**3:result['resource_issue']='RSS_EXCEEDS1GIB';exitcode=2;result['native_exit']=exitcode
  put('result.json',result);put('read_ledger.json',{'reads':ledger,'bytes':dict(totals),'old_original_reads':0,'math_kernel_calls':0,'unique_reads':len(ledger),'threads':2,'accounting':'explicit data/control opens; runtime standard library/site package loads excluded'})
  print(json.dumps(result,ensure_ascii=False),flush=True)
 sys.exit(exitcode)
if __name__=='__main__':main()
