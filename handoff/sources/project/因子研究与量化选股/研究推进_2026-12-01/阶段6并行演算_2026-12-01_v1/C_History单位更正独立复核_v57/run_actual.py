"""C57 released History unit-only correction comparison. No mathematical kernels."""
from pathlib import Path
import os,sys,json,gzip,hashlib,types,time,resource,traceback
from datetime import datetime,timezone
H=Path(__file__).resolve().parent;N=H.parent;C56=N/'C_HistoryBeta真实独立对照_v56';C55=N/'C_HistoryBeta三来源独立比较准备_v55';C54=N/'C_FISCAL162更正独立复核准备_v54';A=N/'A_History2真实输出单位更正_v58';B=N/'B_History2输出单位边界_v45';MiB=1024**2
MANIFEST='8ffba03e284ff6c92afd105f8602e1c093317b50839d31541877bab7a5465b75'
def sha(b):return hashlib.sha256(b).hexdigest()
def module(name,p,b):
 m=types.ModuleType(name);m.__file__=str(p);exec(compile(b,str(p),'exec'),m.__dict__);return m

def main():
 start=time.monotonic();ledger=[];cache={};totals={};result={};exitcode=2
 def read(p,domain='control',pin=None):
  p=Path(p).resolve()
  if str(p)in cache:return cache[str(p)]
  if domain=='new_part'and(p.parent!=A or not p.name.startswith('HISTORY2_unit_corrected_')):raise ValueError('EXACT_A58_NEW_PARTS_ONLY')
  if domain=='own_checkpoint'and not p.is_relative_to(C56/'verified_buffers'):raise ValueError('EXACT_C56_CACHE_ONLY')
  s=p.stat();cap={'new_part':8*MiB,'own_checkpoint':16*MiB,'control':32*MiB}[domain]
  if totals.get(domain,0)+s.st_size>cap or domain=='new_part'and 6665248+totals.get(domain,0)+s.st_size>16*MiB:raise ValueError('CAP_BEFORE_READ')
  with p.open('rb')as f:b=f.read(s.st_size+1)
  end=p.stat();digest=sha(b);totals[domain]=totals.get(domain,0)+len(b);ledger.append({'path':str(p),'domain':domain,'bytes':len(b),'sha256':digest,'opens':1})
  if(s.st_size,s.st_mtime_ns)!=(end.st_size,end.st_mtime_ns):raise ValueError('READ_DRIFT')
  if pin and(len(b)!=pin['bytes']or digest!=pin['sha256']):raise ValueError('PIN:'+p.name)
  cache[str(p)]=b;return b
 op=N/'B_阶段6统一调用_v18/output_handling.py';output=module('c57_output',op,read(op));out=output.OutputRoot(H,16*MiB)
 def put(name,x):out.write_json(name,x)
 put('actual_start.json',{'pid':os.getpid(),'at':datetime.now(timezone.utc).isoformat(),'command':sys.argv,'scope':'A58 unit-only 21parts 5180rows','A58_manifest_sha256':MANIFEST,'original_old_read_cap':0,'math_calls':0})
 print(json.dumps({'stage':'START_UNIT_ONLY_COMPARISON','pid':os.getpid()}),flush=True)
 try:
  ab=read(A/'delivery_manifest.json')
  if sha(ab)!=MANIFEST:raise ValueError('A58_FROZEN_MANIFEST')
  am=json.loads(ab);apins={p['relative_path']:p for p in am['files']}
  commitbytes=read(A/'incremental_commit.json',pin=apins['incremental_commit.json'])
  if len(commitbytes)!=8872 or sha(commitbytes)!='5b371fea783e175672be366de78295a3c52e5605b6fd5f13c04ac7a076343809':raise ValueError('FIXED_INCREMENTAL_COMMIT')
  commit=json.loads(commitbytes)
  if commit['batch']!='HISTORY2'or len(commit['parts'])!=21:raise ValueError('EXACT_21_PART_SCOPE')
  prep=json.loads(read(H/'readset_preparation.json'))
  cb=read(C56/'delivery_manifest.json')
  if sha(cb)!=prep['C56_manifest_sha256']:raise ValueError('FROZEN_C56_MANIFEST')
  cpins={r['path']:r for r in json.loads(cb)['files']}
  priorledger=json.loads(read(C56/'read_ledger.json',pin=cpins[str(C56/'read_ledger.json')]))
  controls={r['path']:r for r in priorledger['controls']}
  corepath=N/'C_统一REAL结果对照_v51/compare_only.py';core=module('c57_core',corepath,read(corepath,pin=controls[str(corepath)]))
  adapterpath=C55/'adapters.py';adapter=module('c57_adapter',adapterpath,read(adapterpath,pin=controls[str(adapterpath)]))
  recordpath=C55/'source_bindings.json';records=json.loads(read(recordpath,pin=controls[str(recordpath)]));records={s:r for s,r in records.items()if r['family']=='HISTORY2'}
  wb=read(C54/'delivery_manifest.json')
  if sha(wb)!='4ce8701f958858103f2b6f665b5aeb7b17dd72b816ea440b32fbf209539e086e':raise ValueError('C54_FROZEN_MANIFEST')
  wpath=C54/'verify_rows.py';wpin=next(r for r in json.loads(wb)['files']if r['path']==str(wpath));wire=module('c57_wire',wpath,read(wpath,pin=wpin))
  checker=module('c57_checker',H/'check_rows.py',read(H/'check_rows.py'))
  bb=read(B/'delivery_manifest.json')
  if sha(bb)!=am['B45_manifest_sha256']:raise ValueError('B45_FROZEN_MAPPING_MANIFEST')
  bpins={r['relative_path']:r for r in json.loads(bb)['files']}
  bcode=read(B/'history_units.py',pin=bpins['history_units.py'])
  if sha(bcode)!=am['boundary_sha256']:raise ValueError('B45_CODE_PIN')
  mapping=json.loads(read(B/'unit_mapping.json',pin=bpins['unit_mapping.json']))
  prior={}
  for r in prep['cached_inputs']:
   p=Path(r['checkpoint_pin']['path']);pin=cpins[str(p)]
   if pin['sha256']!=r['checkpoint_pin']['sha256']:raise ValueError('PREP_CACHE_PIN')
   original=gzip.decompress(read(p,'own_checkpoint',pin))
   if sha(original)!=r['original_pin']['sha256']or len(original)!=r['original_pin']['bytes']:raise ValueError('RECOVERED_ORIGINAL_PIN')
   prior[r['original_pin']['path']]=original
  parentbytes=prior[commit['parent_commit']['path']]
  if sha(parentbytes)!=commit['parent_commit']['sha256']or sha(parentbytes)!='3422b0746cdcc6096f09bf128d2e22310f9010e4c2fff4fac4c0530228128736':raise ValueError('EXACT_PARENT_COMMIT')
  pc=core.decode_wire(json.loads(parentbytes));oldwire=[];newwire=[];newpartbytes=0
  if len(pc['parts'])!=21:raise ValueError('EXACT_PARENT21')
  for i,(r,pp)in enumerate(zip(commit['parts'],pc['parts'])):
   if r['path']!=f'HISTORY2_unit_corrected_{i:05}.jsonl.gz'or r['parent_part']!=pp:raise ValueError('PARENT_PART_PIN_CHAIN')
   if {k:r[k]for k in ('bytes','sha256')}!={k:apins[r['path']][k]for k in ('bytes','sha256')}:raise ValueError('COMMIT_MANIFEST_PART_PIN')
   original=prior[str(Path(commit['parent_commit']['path']).parent.parent/pp['path'])]
   parents=[json.loads(x)for x in gzip.decompress(original).splitlines()]
   b=read(A/r['path'],'new_part',r);newpartbytes+=len(b)
   out.write_bytes('verified_new_parts/'+r['path'],b)
   rows=core.decode_part(b,max_uncompressed=32*MiB);nw=[json.loads(x)for x in gzip.decompress(b).splitlines()]
   if len(nw)!=r['rows']or len(parents)!=r['rows']or len(rows)!=r['rows']:raise ValueError('PART_ROW_COUNT')
   oldwire.extend(parents);newwire.extend(nw)
  if newpartbytes!=190431:raise ValueError('EXACT_NEW_PART_BYTES')
  p=next(k for k in prior if k.endswith('/features_REAL.parquet'))
  import pyarrow as pa,pyarrow.parquet as pq
  pa.set_cpu_count(2);pa.set_io_thread_count(2)
  reference=pq.read_table(pa.BufferReader(prior[p])).to_pylist()
  compared=checker.verify_supplied(oldwire,newwire,reference,records,mapping,core,adapter,wire)
  put('full_comparison.json',compared)
  if compared['states']!={'HELD':4728,'SOURCE_NULL':428,'FINITE':24}:raise ValueError('FIXED_STATES_PRESERVED')
  exitcode=0 if compared['status']=='MATCH_UNIT_ONLY_AND_EFFECTIVE_REFERENCE'else 2
  result={'status':'PASS_ONLY5180_UNIT_BASIS_CORRECTED'if exitcode==0 else'ISSUES','rows':5180,'sources':2,'changes':compared['wire']['changed_counts'],'units':compared['wire']['unit_counts'],'states':compared['states'],'wire_violations':len(compared['wire']['differences']),'effective_reference':compared['effective_reference']['status'],'effective_reference_differences':len(compared['effective_reference']['differences']),'no_fields_added_or_removed':compared['wire']['status']=='MATCH_ONLY_UNIT_BASIS_CHANGED','A58_manifest_sha256':MANIFEST,'parent_commit_sha256':sha(parentbytes),'original_old_result_reads':0,'math_calls':0,'new_parts':21,'original_C56_unit_issues_and_exit2_retained':True,'exact_type_and_text_preserved':True,'tolerance':'NONE; Decimal text/tags and all non-unit wire fields unchanged; exact reference Decimal equality'}
 except BaseException as e:put('failure.json',{'error':str(e),'traceback':traceback.format_exc()});result={'status':'ISSUES','error':str(e)};exitcode=2
 finally:
  rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin'else 1024)
  if rss>1024**3:result['RSS_issue']='CAP_EXCEEDED';exitcode=2
  result.update(pid=os.getpid(),native_exit=exitcode,rss_peak_bytes=rss,elapsed_s=time.monotonic()-start,read_bytes=totals,cumulative_new_result_bytes=6665248+totals.get('new_part',0))
  put('actual_result.json',result);put('actual_read_ledger.json',{'reads':ledger,'bytes':totals,'old_original_reads':0,'new_part_opens':sum(r['domain']=='new_part'for r in ledger),'each_file_once':len(ledger)==len({r['path']for r in ledger}),'math_calls':0,'scope_accounting':'Explicit task controls/checkpoints/parts, interpreter libraries excluded; preparation/finalization separately recorded'})
  print(json.dumps(result,ensure_ascii=False),flush=True)
 sys.exit(exitcode)
if __name__=='__main__':main()
