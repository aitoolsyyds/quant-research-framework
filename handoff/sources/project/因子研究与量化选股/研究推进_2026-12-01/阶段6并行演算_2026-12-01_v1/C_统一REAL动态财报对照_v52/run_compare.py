"""C52 compare only: committed DYNAMIC34/FISCAL162 vs A49 exact old results.
Each original result opened once, same buffer SHA/decode. No kernel imports.
"""
from pathlib import Path
import os,sys,hashlib,json,gzip,io,time,resource,types,importlib.util,zlib,traceback,gc
from collections import Counter,defaultdict
from datetime import datetime,timezone
H=Path(__file__).resolve().parent;N=H.parent;C51=N/'C_统一REAL结果对照_v51'
RUN=N/'D_统一REAL分批运行_v47/runs/real_remaining4_fixed202012_recovery_v3'
FAMILIES=('DYNAMIC34','FISCAL162');MiB=1024**2
BASE={'old':25436172,'new':1871356};CAP={'old':64*MiB,'new':16*MiB}
def sha(raw):return hashlib.sha256(raw).hexdigest()
def load_code(name,path,raw):
 m=types.ModuleType(name);m.__file__=str(path);sys.modules[name]=m;exec(compile(raw,str(path),'exec'),m.__dict__);return m

def main():
 started=time.monotonic();control={};controls=[];reads=[];ownrefs=[];usage=dict(BASE);buffers=0;phase='start';exitcode=2
 def control_read(p):
  p=Path(p).resolve();s=str(p)
  if s not in control:
   b=p.read_bytes();controls.append({'path':s,'bytes':len(b),'sha256':sha(b),'opens':1})
   if sum(r['bytes']for r in controls)>64*MiB:raise ValueError('CONTROL_READ_CAP')
   control[s]=b
  return control[s]
 outputcode=N/'B_阶段6统一调用_v18/output_handling.py';output=load_code('c52_output',outputcode,control_read(outputcode));out=output.OutputRoot(H,32*MiB)
 # Pin inherited comparator against its immutable C51 manifest before executing.
 manifest=json.loads(control_read(C51/'delivery_manifest.json'));expected=next(r for r in manifest['files']if r['path']==str(C51/'compare_only.py'))
 raw=control_read(C51/'compare_only.py')
 if sha(raw)!=expected['sha256']or len(raw)!=expected['bytes']:raise ValueError('FROZEN_C51_COMPARE_PIN')
 core=load_code('c52_core',C51/'compare_only.py',raw)
 adapter=load_code('c52_adapter',H/'adapter.py',control_read(H/'adapter.py'))
 plan=json.loads(control_read(C51/'compare_readset.json'));bindings=json.loads(control_read(C51/'source_bindings.json'))
 specs={}
 for folder in ('D_财报155上下文缺失与合并修复_v31','D_有符号角色七项共享上下文_v32'):
  p=N/folder/'specs.json';specs.update(json.loads(control_read(p))['records'])
 # Start evidence precedes any committed or old value body read.
 codepin=control_read(H/'run_compare.py');out.write_json('start.json',{'pid':os.getpid(),'started_at':datetime.now(timezone.utc).isoformat(),'scope':FAMILIES,'run':str(RUN),'base_bytes':BASE,'caps':CAP,'own_code_sha256':sha(codepin),'inherited_core':expected,'command':sys.argv,'math_calls':0})
 print(json.dumps({'phase':'START_COMPARE_ONLY','pid':os.getpid(),'scope':FAMILIES}),flush=True)
 def write(name,raw):
  out.write_bytes(name,raw);ownrefs.append({'path':name,'bytes':len(raw),'sha256':sha(raw)})
 def read(path,domain,pin=None):
  nonlocal buffers
  path=Path(path).resolve();s=str(path)
  if any(r['path']==s for r in reads):raise ValueError('RESULT_ONE_OPEN_ONLY')
  if domain=='old':
   whitelist={r['path']:r for b in FAMILIES for r in plan['families'][b]['comparison_only']}
   if s not in whitelist or pin!=whitelist[s]:raise ValueError('EXACT_A49_OLD_RESULT_WHITELIST')
  else:
   if not path.is_relative_to(RUN)or any(p.is_symlink()for p in [path,*path.parents]if p.is_relative_to(RUN)):raise ValueError('COMMITTED_RUN_PATH_SCOPE')
  before=path.stat()
  if usage[domain]+before.st_size>CAP[domain]:raise ValueError('RESULT_CAP_BEFORE_OPEN')
  with path.open('rb')as f:raw=f.read(before.st_size+1)
  usage[domain]+=len(raw);after=path.stat();digest=sha(raw)
  r={'path':s,'domain':domain,'bytes':len(raw),'sha256':digest,'opens':1,'before_mtime_ns':before.st_mtime_ns,'after_mtime_ns':after.st_mtime_ns};reads.append(r)
  if (before.st_size,before.st_mtime_ns)!=(after.st_size,after.st_mtime_ns):raise ValueError('RESULT_DRIFT')
  if pin and(len(raw)!=pin['bytes']or digest!=pin['sha256']):raise ValueError('EXACT_RESULT_PIN')
  # Verified recoverable source buffers; new gzip parts remain as-is, others compressed.
  checkpoint=f'verified_buffers/{len(reads):04}.gz';body=gzip.compress(raw,mtime=0);write(checkpoint,body);r['checkpoint']=checkpoint;r['checkpoint_sha256']=sha(body)
  buffers+=len(raw);return raw
 summaries={};detailed=zlib.compressobj(level=6,wbits=31);chunks=[];diffcounts=Counter();samples=[];numericdiffs=0;normalizationerrors=0;allstates={}
 def difference(d,batch,source):
  nonlocal numericdiffs,normalizationerrors
  d=dict(d,family=batch,source_id=source);diffcounts[(batch,d.get('kind','UNKNOWN'),str(d.get('field','')))]+=1
  if d.get('kind')in ('FLOAT_VALUE','TOLERANCE_UNBOUND','EXACT_VALUE_OR_TYPE','FLOAT_TYPE','ZERO_NULL_OR_STATE'):numericdiffs+=1
  if d.get('kind')=='NORMALIZATION':normalizationerrors+=1
  if len(samples)<100:samples.append(d)
  fragment=detailed.compress((json.dumps(d,ensure_ascii=False,separators=(',',':'),default=str,allow_nan=False)+'\n').encode())
  if fragment:chunks.append(fragment)
 def scope_check(r,batch):
  b=bindings.get(r['source_id'])
  if not b or b['family']!=batch or r['security_id']not in b['scope_output_ids']or r['component_id']not in b['components']or r['period_id']!='202012'or r['parameters']!=b['parameters']:raise ValueError('EXACT_SOURCE_SECURITY_COMPONENT_PERIOD_PARAMETERS_SCOPE')
 def observe():
  rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin'else 1024)
  if rss>1024**3:raise MemoryError('RSS_CAP_1GIB')
  return rss
 try:
  import pyarrow as pa,pyarrow.parquet as pq
  pa.set_cpu_count(2);pa.set_io_thread_count(2)
  for batch in FAMILIES:
   phase=batch+':new';new=defaultdict(list);old=defaultdict(list);count=0;states=Counter();seenparts=set()
   commitpath=RUN/'commits'/f'{batch}.json';commit=core.decode_wire(json.loads(read(commitpath,'new')))
   if commit['batch']!=batch:raise ValueError('COMMIT_BATCH')
   for index,pin in enumerate(commit['parts']):
    rel=Path(pin['path'])
    if rel.as_posix()!=f'parts/{batch}_{index:05}.jsonl.gz'or pin['path']in seenparts:raise ValueError('CONTIGUOUS_UNIQUE_PART_NAMES')
    seenparts.add(pin['path']);raw=read(RUN/rel,'new',pin);rows=core.decode_part(raw,max_uncompressed=32*MiB)
    if len(rows)!=256 and index<len(commit['parts'])-1:raise ValueError('NONFINAL_PART_256_ROWS')
    for row in rows:
     count+=1;states[row.get('state')]+=1
     try:r=core.normalize_new(row);scope_check(r,batch);new[r['source_id']].append(r)
     except Exception as e:difference({'kind':'NORMALIZATION','side':'new','security_id':row.get('security_id'),'error':str(e)},batch,row.get('source_id'))
    del raw,rows;observe()
   rp=commit['receipt'];rel=Path(rp['path'])
   if rel.as_posix()!=f'receipts/{batch}.json':raise ValueError('EXACT_RECEIPT_PATH')
   receipt=core.decode_wire(json.loads(read(RUN/rel,'new',rp)))
   if count!=commit['rows']or dict(states)!=commit['states']or count!=plan['families'][batch]['expected_rows']:raise ValueError('COMMIT_ROWS_STATES_EXPECTED_KEYS')
   phase=batch+':old';oldcount=0;provenance=0;boundfields=Counter()
   for pin in plan['families'][batch]['comparison_only']:
    raw=read(pin['path'],'old',pin)
    if pin['path'].endswith('.parquet'):
     table=pq.read_table(pa.BufferReader(raw));rows=table.to_pylist();del table
    else:
     obj=json.loads(raw);rows=obj['rows'] if isinstance(obj,dict) else obj
    if not isinstance(rows,list):raise ValueError('OLD_ROWS_ARRAY')
    for row in rows:
     oldcount+=1;sid=row.get('source_id');b=bindings.get(sid)
     try:
      if not b or b['family']!=batch:raise ValueError('UNEXPECTED_OLD_SOURCE')
      r=adapter.adapt_old(row,batch,dict(b,source_id=sid),specs.get(sid),core);scope_check(r,batch);old[sid].append(r)
      provenance+=int(r['projection_proof'].get('legacy_provenance_parameters_verified',False));boundfields.update(r.get('bound_fields',[]))
     except Exception as e:difference({'kind':'NORMALIZATION','side':'old','security_id':row.get('security_id'),'error':str(e),'field_names':sorted(row)},batch,sid)
    del raw,rows
    if 'obj'in locals():del obj
    observe()
   if oldcount!=plan['families'][batch]['expected_rows']:raise ValueError('OLD_EXPECTED_ROW_COUNT')
   phase=batch+':compare';before=sum(diffcounts.values());source_summaries={};exactfloats=0
   # Source-by-source compare avoids unbounded all-family differences materialization.
   for sid in plan['families'][batch]['sources']:
    result=core.compare_rows(old.get(sid,[]),new.get(sid,[]))
    source_summaries[sid]={'old_rows':result['old_rows'],'new_rows':result['new_rows'],'status':result['status'],'counts':result['counts']}
    for d in result['differences']:difference(d,batch,sid)
    old.pop(sid,None);new.pop(sid,None)
   if old or new:raise ValueError('UNREGISTERED_REMAINING_SOURCE')
   sums={'family':batch,'rows':count,'old_rows':oldcount,'states':dict(states),'sources':len(source_summaries),'source_results':source_summaries,'verified_legacy_provenance_parameters':provenance,'explicit_metadata_bound_fields':dict(boundfields),'differences_during_comparison':sum(diffcounts.values())-before,'rss_peak':observe()}
   summaries[batch]=sums;allstates[batch]=dict(states);write(batch+'_summary.json',(json.dumps(sums,ensure_ascii=False,indent=2)+'\n').encode())
   print(json.dumps({'phase':'FAMILY_COMPARED','family':batch,'rows':count,'difference_total':sum(diffcounts.values()),'normalization_errors':normalizationerrors,'rss':observe()}),flush=True)
   del old,new,source_summaries;gc.collect()
  exitcode=0 if not diffcounts else 2
 except BaseException as e:
  write('failure.json',(json.dumps({'phase':phase,'error':str(e),'traceback':traceback.format_exc(),'exit':2},ensure_ascii=False)+'\n').encode());exitcode=2
 finally:
  chunks.append(detailed.flush());write('differences.jsonl.gz',b''.join(chunks))
  result={'status':'MATCH'if exitcode==0 else 'ISSUES','actual_exit':exitcode,'pid':os.getpid(),'elapsed_s':time.monotonic()-started,'rss_peak_bytes':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin'else 1024),'difference_counts':[{'family':k[0],'kind':k[1],'field':k[2],'n':v}for k,v in sorted(diffcounts.items())],'difference_total':sum(diffcounts.values()),'numeric_differences':numericdiffs,'normalization_errors':normalizationerrors,'samples':samples,'family_rows':{b:r['rows']for b,r in summaries.items()},'base_result_bytes':BASE,'cumulative_result_bytes':usage,'this_phase_result_bytes':{d:usage[d]-BASE[d]for d in usage},'raw_input_reads':0,'math_kernel_calls':0,'uncommitted_family_reads':0,'floating_policy':'hex exact; unequal without evidence-bound tolerance reports TOLERANCE_UNBOUND','resource_accounting':'payload bytes each original open exact; control reads explicitly routed through control_read; interpreter/site packages excluded; own final manifest hashing recorded separately'}
  write('result.json',(json.dumps(result,ensure_ascii=False,indent=2,default=str)+'\n').encode())
  write('read_ledger.json',(json.dumps({'reads':reads,'control_reads':controls,'control_bytes':sum(r['bytes']for r in controls),'result_bytes':usage,'this_phase_bytes':{d:usage[d]-BASE[d]for d in usage},'original_opens':len(reads),'unique_originals':len({r['path']for r in reads}),'own_buffer_checkpoint_raw_bytes':buffers,'output_refs':ownrefs.copy()},ensure_ascii=False,indent=2)+'\n').encode())
  print(json.dumps({k:result[k]for k in ('status','actual_exit','pid','elapsed_s','rss_peak_bytes','difference_total','numeric_differences','normalization_errors','this_phase_result_bytes')}),flush=True)
 sys.exit(exitcode)
if __name__=='__main__':main()
