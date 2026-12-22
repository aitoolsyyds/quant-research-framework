"""C54 actual compare-only release: A55 four parts; prior originals never opened."""
from pathlib import Path
import json,gzip,hashlib,types,os,sys,time,resource,traceback
from collections import Counter
from datetime import datetime,timezone
H=Path(__file__).resolve().parent;N=H.parent;A=N/'A_FISCAL162真实输出单位更正_v55';C52=N/'C_统一REAL动态财报对照_v52';C51=N/'C_统一REAL结果对照_v51'
MANIFEST='2bb07566edb4d937a6fd293747469a99d89b3570ff124818faf453df5e9a93b0';MiB=1024**2
def sha(b):return hashlib.sha256(b).hexdigest()
def module(name,p,b):
 m=types.ModuleType(name);m.__file__=str(p);exec(compile(b,str(p),'exec'),m.__dict__);return m

def main():
 start=time.monotonic();ledger=[];cache={};totals=Counter();exitcode=2;result={}
 def read(p,domain,pin=None):
  p=Path(p).resolve()
  if str(p)in cache:return cache[str(p)]
  if domain=='new_part'and(p.parent!=A or not p.name.startswith('FISCAL162_unit_corrected_')):raise ValueError('EXACT_A55_NEW_PART_SCOPE')
  if domain=='own_checkpoint'and not p.is_relative_to(C52/'verified_buffers'):raise ValueError('EXACT_C52_OWN_CACHE_SCOPE')
  before=p.stat();cap={'control':32*MiB,'new_part':16*MiB,'own_checkpoint':16*MiB}[domain]
  if totals[domain]+before.st_size>cap:raise ValueError('CAP_BEFORE_OPEN')
  with p.open('rb')as f:b=f.read(before.st_size+1)
  after=p.stat();totals[domain]+=len(b);digest=sha(b);ledger.append({'path':str(p),'domain':domain,'bytes':len(b),'sha256':digest,'opens':1})
  if(before.st_size,before.st_mtime_ns)!=(after.st_size,after.st_mtime_ns):raise ValueError('DRIFT')
  if pin and(len(b)!=pin['bytes']or digest!=pin['sha256']):raise ValueError('PIN:'+p.name)
  cache[str(p)]=b;return b
 op=N/'B_阶段6统一调用_v18/output_handling.py';output=module('c54_output',op,read(op,'control'));out=output.OutputRoot(H,16*MiB)
 def put(name,x):out.write_json(name,x)
 put('actual_start.json',{'pid':os.getpid(),'at':datetime.now(timezone.utc).isoformat(),'command':sys.argv,'scope':'A55 four committed correction parts 810rows','new_manifest_sha256':MANIFEST,'old_original_cap':0})
 print(json.dumps({'stage':'START','pid':os.getpid()}),flush=True)
 try:
  mb=read(A/'delivery_manifest.json','control')
  if sha(mb)!=MANIFEST:raise ValueError('A55_FROZEN_MANIFEST')
  am=json.loads(mb);apins={r['relative_path']:r for r in am['files']}
  commit=json.loads(read(A/'incremental_commit.json','control',apins['incremental_commit.json']))
  if commit['batch']!='FISCAL162'or len(commit['parts'])!=4:raise ValueError('EXACT_FOUR_PART_COMMIT')
  prep=json.loads(read(H/'readset_preparation.json','control'))
  cm=read(C52/'delivery_manifest.json','control')
  if sha(cm)!=prep['parent_C52_manifest_sha256']:raise ValueError('C52_FROZEN_MANIFEST')
  cpins={r['path']:r for r in json.loads(cm)['files']}
  l=json.loads(read(C52/'read_ledger.json','control',cpins[str(C52/'read_ledger.json')]))
  controls={r['path']:r for r in l['control_reads']}
  corepath=C51/'compare_only.py';core=module('c54_core',corepath,read(corepath,'control',controls[str(corepath)]))
  adapterpath=C52/'adapter.py';adapter=module('c54_adapter',adapterpath,read(adapterpath,'control',cpins[str(adapterpath)]))
  vx=module('c54_wire',H/'verify_rows.py',read(H/'verify_rows.py','control'))
  bindingpath=C51/'source_bindings.json';records=json.loads(read(bindingpath,'control',controls[str(bindingpath)]))
  records={sid:r for sid,r in records.items()if r['family']=='FISCAL162'}
  if len(records)!=162:raise ValueError('EXACT162_REGISTERED_SOURCES')
  specs={}
  for folder in ('D_财报155上下文缺失与合并修复_v31','D_有符号角色七项共享上下文_v32'):
   p=N/folder/'specs.json';specs.update(json.loads(read(p,'control',controls[str(p)]))['records'])
  prior={}
  for item in prep['cached_parent_and_reference']:
   p=Path(item['checkpoint_pin']['path']);pin=cpins[str(p)]
   if pin['sha256']!=item['checkpoint_pin']['sha256']:raise ValueError('PREP_CHECKPOINT_PIN')
   b=gzip.decompress(read(p,'own_checkpoint',pin));original=item['original_pin']
   if len(b)!=original['bytes']or sha(b)!=original['sha256']:raise ValueError('RECOVERED_ORIGINAL_BYTES')
   prior[original['path']]=b
  commitpath=commit['parent_commit']['path'];cb=prior[commitpath]
  if sha(cb)!=commit['parent_commit']['sha256']or sha(cb)!='9deddfafa948f762bcb9e2b90275c902160ef6ad31dbd0e763afee1fcb1565ba':raise ValueError('PARENT_COMMIT_EXACT')
  pc=core.decode_wire(json.loads(cb));parentrows=[];newrows=[]
  for i,(part,parentpin)in enumerate(zip(commit['parts'],pc['parts'])):
   if part['path']!=f'FISCAL162_unit_corrected_{i:05}.jsonl.gz'or part['parent_part']!=parentpin:raise ValueError('EXACT_PART_PARENT_CHAIN')
   if part['sha256']!=apins[part['path']]['sha256']or part['bytes']!=apins[part['path']]['bytes']:raise ValueError('MANIFEST_COMMIT_PART_PIN')
   parentpath=str(Path(commitpath).parent.parent/parentpin['path']);praw=prior[parentpath]
   wire=[json.loads(x)for x in gzip.decompress(praw).splitlines()]
   raw=read(A/part['path'],'new_part',part)
   # Persist the newly verified bytes before parsing, even if a later check fails.
   out.write_bytes('verified_new_parts/'+part['path'],raw)
   decoded=core.decode_part(raw,max_uncompressed=32*MiB)
   nw=[json.loads(x)for x in gzip.decompress(raw).splitlines()]
   if len(nw)!=part['rows']or len(wire)!=part['rows']or len(decoded)!=part['rows']:raise ValueError('PART_ROWS')
   parentrows.extend(wire);newrows.extend(nw)
  reference=[]
  for path,b in prior.items():
   if '/native_batch_'in path:reference.extend(json.loads(b)['rows'])
  if len(reference)!=810 or len(parentrows)!=810 or len(newrows)!=810:raise ValueError('FULL810')
  unitbind={}
  for row in reference:
   sid=row['source_id'];unit=row['output_unit']
   if sid not in records:raise ValueError('REFERENCE_REGISTERED_SOURCE')
   if sid in unitbind and unitbind[sid]['output_unit']!=unit:raise ValueError('SOURCE_UNIT_INCONSISTENT')
   unitbind[sid]={'security_ids':records[sid]['scope_output_ids'],'components':records[sid]['components'],'output_unit':unit}
  if set(unitbind)!=set(records):raise ValueError('FULL162_UNIT_BINDINGS')
  invariance=vx.verify_wire_invariance(parentrows,newrows,unitbind)
  reference_result=vx.compare_to_effective_reference(reference,newrows,records,specs,core,adapter)
  put('wire_invariance.json',invariance);put('effective_reference_comparison.json',reference_result)
  exitcode=0 if invariance['status']=='MATCH_ONLY_UNIT_BASIS_CHANGED'and reference_result['status']=='MATCH'else 2
  result={'status':'PASS_ONLY810_UNIT_BASIS_CORRECTED'if exitcode==0 else'ISSUES','rows':810,'sources':162,'all_key_type_value_state_clock_version_parameter_locator_fields_unchanged':invariance['status']=='MATCH_ONLY_UNIT_BASIS_CHANGED','changed_counts':invariance['changed_counts'],'unit_counts':invariance['unit_counts'],'states':invariance['state_counts'],'full_reference_comparison':reference_result['status'],'full_reference_differences':len(reference_result['differences']),'wire_violations':len(invariance['differences']),'A55_manifest_sha256':MANIFEST,'parent_commit_sha256':sha(cb),'new_part_count':4,'old_original_reads':0,'market_input_reads':0,'math_calls':0,'C52_original810_unit_differences_retained':True,'approximate_tolerance_used':False}
 except BaseException as e:
  put('failure.json',{'error':str(e),'traceback':traceback.format_exc()});result={'status':'ISSUES','error':str(e)};exitcode=2
 finally:
  rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin'else 1024)
  if rss>1024**3:result['RSS_issue']='EXCEEDS1GIB';exitcode=2
  result.update(pid=os.getpid(),native_exit=exitcode,rss_peak_bytes=rss,elapsed_s=time.monotonic()-start,read_bytes=dict(totals))
  put('actual_result.json',result);put('actual_read_ledger.json',{'reads':ledger,'bytes':dict(totals),'new_parts':4,'old_original_reads':0,'math_calls':0,'all_explicit_paths_read_once':len(ledger)==len({r['path']for r in ledger}),'accounting':'Explicit task files; interpreter/site-package loading excluded'})
  print(json.dumps(result,ensure_ascii=False),flush=True)
 sys.exit(exitcode)
if __name__=='__main__':main()
