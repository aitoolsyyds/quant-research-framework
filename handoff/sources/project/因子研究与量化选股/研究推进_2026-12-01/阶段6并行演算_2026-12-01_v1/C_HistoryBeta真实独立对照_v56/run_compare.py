"""C56 released compare-only; C55 frozen adapters, no input/kernel calls."""
from pathlib import Path
import json,gzip,hashlib,types,os,sys,time,resource,traceback,io
from collections import Counter
from datetime import datetime,timezone
H=Path(__file__).resolve().parent;N=H.parent;C55=N/'C_HistoryBeta三来源独立比较准备_v55';C51=N/'C_统一REAL结果对照_v51'
RUN=N/'D_统一REAL分批运行_v47/history_beta_release_v6/runs/real_history_beta_fixed202012_recovery_v6';MiB=1024**2
BASE={'old':36542531,'new':6383173};CAP={'old':64*MiB,'new':16*MiB};PHASECAP={'old':2*MiB,'new':8*MiB}
PINS={'HISTORY2':{'commit':{'bytes':2964,'sha256':'3422b0746cdcc6096f09bf128d2e22310f9010e4c2fff4fac4c0530228128736'},'receipt':{'bytes':954,'sha256':'20f9e03c436b8ad95d4c530deab72bbabecdcf704ee5d76a694a3ffe6ded4b4a'},'rows':5180,'parts':21,'parts_bytes':193535,'states':{'HELD':4728,'SOURCE_NULL':428,'FINITE':24}},'BETA1':{'commit':{'bytes':1609,'sha256':'96caf664d0adb7e546af0fdb467872f7f13ed44880c9b98de75b0b5ae8d517e1'},'receipt':{'bytes':814,'sha256':'9459d136b730f5ec5dee674d9c5ec361df0ff328ac7b6cd3a81daf5a94fb4b9c'},'rows':2590,'parts':11,'parts_bytes':82199,'states':{'FINITE':1623,'SOURCE_NULL':967}}}
def sha(b):return hashlib.sha256(b).hexdigest()
def module(name,path,b):
 m=types.ModuleType(name);m.__file__=str(path);exec(compile(b,str(path),'exec'),m.__dict__);return m

def main():
 started=time.monotonic();controls=[];cache={};reads=[];usage=Counter();summaries={};exitcode=2;phase='start'
 def control(p,pin=None):
  p=Path(p).resolve()
  if str(p)in cache:return cache[str(p)]
  before=p.stat()
  if sum(x['bytes']for x in controls)+before.st_size>32*MiB:raise ValueError('CONTROL_CAP_BEFORE_READ')
  b=p.read_bytes();after=p.stat();digest=sha(b);controls.append({'path':str(p),'bytes':len(b),'sha256':digest,'opens':1})
  if(before.st_size,before.st_mtime_ns)!=(after.st_size,after.st_mtime_ns):raise ValueError('CONTROL_DRIFT')
  if pin and(len(b)!=pin['bytes']or digest!=pin['sha256']):raise ValueError('CONTROL_PIN:'+p.name)
  cache[str(p)]=b;return b
 op=N/'B_阶段6统一调用_v18/output_handling.py';output=module('c56_output',op,control(op));out=output.OutputRoot(H,16*MiB)
 def put(name,x):out.write_json(name,x)
 put('start.json',{'pid':os.getpid(),'at':datetime.now(timezone.utc).isoformat(),'command':sys.argv,'base_bytes':BASE,'phase_caps':PHASECAP,'cumulative_caps':CAP,'new_run':str(RUN),'math_calls':0})
 print(json.dumps({'stage':'START_COMPARE_ONLY','pid':os.getpid(),'scope':['HISTORY2','BETA1']}),flush=True)
 def payload(path,domain,pin):
  path=Path(path).resolve();s=str(path)
  if any(x['path']==s for x in reads):raise ValueError('ONE_PAYLOAD_OPEN_ONLY')
  if domain=='new'and(not path.is_relative_to(RUN)or any(p.is_symlink()for p in [path,*path.parents]if p.is_relative_to(RUN))):raise ValueError('NEW_RUN_SCOPE')
  if domain=='old'and s not in {p['path']for f in plan['families'].values()for p in f['old_comparison_only']}:raise ValueError('EXACT_OLD_TWO_FILE_WHITELIST')
  before=path.stat()
  if usage[domain]+before.st_size>PHASECAP[domain]or BASE[domain]+usage[domain]+before.st_size>CAP[domain]:raise ValueError('RESULT_CAP_BEFORE_OPEN')
  with path.open('rb')as f:b=f.read(before.st_size+1)
  usage[domain]+=len(b);after=path.stat();digest=sha(b);r={'path':s,'domain':domain,'bytes':len(b),'sha256':digest,'opens':1};reads.append(r)
  if(before.st_size,before.st_mtime_ns)!=(after.st_size,after.st_mtime_ns):raise ValueError('RESULT_DRIFT')
  if len(b)!=pin['bytes']or digest!=pin['sha256']:raise ValueError('EXACT_PAYLOAD_SHA_SIZE')
  ck=f'verified_buffers/{len(reads):03}.gz';encoded=gzip.compress(b,mtime=0);out.write_bytes(ck,encoded);r.update(checkpoint=ck,checkpoint_sha256=sha(encoded),checkpoint_bytes=len(encoded));return b
 try:
  mb=control(C55/'delivery_manifest.json')
  if sha(mb)!='230d682eabae74e3c249401abbdb04c46d207f9d0f80a4e9c864b5f665bb7790':raise ValueError('C55_FROZEN_MANIFEST')
  cps={p['path']:p for p in json.loads(mb)['files']}
  plan=json.loads(control(C55/'readset_and_budget.json',cps[str(C55/'readset_and_budget.json')]))
  records=json.loads(control(C55/'source_bindings.json',cps[str(C55/'source_bindings.json')]))
  adapter=module('c56_adapter',C55/'adapters.py',control(C55/'adapters.py',cps[str(C55/'adapters.py')]))
  cmb=control(C51/'delivery_manifest.json')
  if sha(cmb)!='fefada872e7dc01104f0c00f00a968f32218ff2e83574f0b0f4a84d51a7455d0':raise ValueError('C51_FROZEN_MANIFEST')
  cp=next(p for p in json.loads(cmb)['files']if p['path']==str(C51/'compare_only.py'))
  core=module('c56_core',C51/'compare_only.py',control(C51/'compare_only.py',cp))
  import pyarrow as pa,pyarrow.parquet as pq
  pa.set_cpu_count(2);pa.set_io_thread_count(2)
  for batch in ('HISTORY2','BETA1'):
   phase=batch;contract=PINS[batch];commit=core.decode_wire(json.loads(payload(RUN/'commits'/f'{batch}.json','new',contract['commit'])))
   if commit['batch']!=batch or len(commit['parts'])!=contract['parts']or commit['rows']!=contract['rows']or commit['states']!=contract['states']:raise ValueError('FIXED_COMMIT_COUNTS_STATES')
   new=[];partbytes=0
   for i,pin in enumerate(commit['parts']):
    if pin['path']!=f'parts/{batch}_{i:05}.jsonl.gz':raise ValueError('UNIQUE_CONTIGUOUS_PART_NAMES')
    b=payload(RUN/pin['path'],'new',pin);partbytes+=len(b);rows=core.decode_part(b,max_uncompressed=32*MiB)
    if i<len(commit['parts'])-1 and len(rows)!=256:raise ValueError('FULL_NONFINAL_PART')
    new.extend(core.normalize_new(r)for r in rows)
   if partbytes!=contract['parts_bytes']or len(new)!=contract['rows']or dict(Counter(r['state']for r in new))!=contract['states']:raise ValueError('PART_ROWS_BYTES_STATES')
   rp=commit['receipt']
   if rp['path']!=f'receipts/{batch}.json'or {k:rp[k]for k in ('bytes','sha256')}!=contract['receipt']:raise ValueError('RECEIPT_PIN')
   payload(RUN/rp['path'],'new',rp)
   old=[];proof=Counter()
   for pin in plan['families'][batch]['old_comparison_only']:
    b=payload(pin['path'],'old',pin)
    rawrows=pq.read_table(pa.BufferReader(b)).to_pylist()if pin['path'].endswith('.parquet')else json.loads(b)
    for row in rawrows:
     sid=row.get('source_id');rec=records.get(sid)
     if not rec or rec['family']!=batch:raise ValueError('OLD_EXACT_FAMILY_SOURCE')
     projected=(adapter.history_old if batch=='HISTORY2'else adapter.beta_old)(row,dict(rec,source_id=sid),core)
     old.append(projected);proof.update(projected['projection_proof'].get('metadata_bound_not_wire_observed',[]))
   compared=core.compare_rows(old,new)
   scope_errors=[];familyrecords={s:r for s,r in records.items()if r['family']==batch}
   expectedkeys={(sid,p,c,'202012')for sid,r in familyrecords.items()for p in r['scope_output_ids']for c in r['components']}
   for side,rows in [('old',old),('new',new)]:
    keys=[]
    for r in rows:
     keys.append((r['source_id'],r['security_id'],r['component_id'],r['period_id']));bind=familyrecords.get(r['source_id'])
     if not bind or r['parameters']!=bind['parameters']:scope_errors.append({'side':side,'error':'SOURCE_OR_PARAMETERS','key':core.key(r)})
    if len(keys)!=len(set(keys))or set(keys)!=expectedkeys:scope_errors.append({'side':side,'error':'COMPLETE_EXACT_KEYS'})
   compared.update(family=batch,expected_rows=contract['rows'],expected_sources=len(familyrecords),scope_errors=scope_errors,old_states=dict(Counter(r['state']for r in old)),new_states=dict(Counter(r['state']for r in new)),metadata_bound_fields=dict(proof))
   if scope_errors:compared['status']='ISSUES'
   put(batch+'_comparison.json',compared)
   numeric=[d for d in compared['differences']if d['kind']in ('TOLERANCE_UNBOUND','FLOAT_VALUE','EXACT_VALUE_OR_TYPE','FLOAT_TYPE','ZERO_NULL_OR_STATE')]
   categories=Counter((d['kind'],d.get('field',''))for d in compared['differences'])
   summaries[batch]={'status':compared['status'],'rows':len(new),'old_rows':len(old),'scope_errors':len(scope_errors),'numeric_differences':len(numeric),'total_differences':len(compared['differences']),'difference_categories':[{'kind':k[0],'field':k[1],'n':v}for k,v in categories.items()],'states':compared['new_states']}
   print(json.dumps({'stage':'FAMILY_COMPARED','family':batch,**summaries[batch]},ensure_ascii=False),flush=True)
  exitcode=0 if all(r['status']=='MATCH'for r in summaries.values())else 2
 except BaseException as e:put('failure.json',{'phase':phase,'error':str(e),'traceback':traceback.format_exc()});exitcode=2
 finally:
  rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin'else 1024)
  if rss>1024**3:exitcode=2
  result={'status':'MATCH'if exitcode==0 else'ISSUES','native_exit':exitcode,'pid':os.getpid(),'elapsed_s':time.monotonic()-started,'rss_peak_bytes':rss,'families':summaries,'this_phase_bytes':dict(usage),'cumulative_bytes':{d:BASE[d]+usage[d]for d in BASE},'control_bytes':sum(r['bytes']for r in controls),'original_input_reads':0,'mathematical_kernels':0,'efficacy':0,'source_contract_limits':'Result comparison only, not independent reexecution of historical cohorts/full reference domain. History unit declared via public contract, not present in thin old wire.'}
  put('result.json',result);put('read_ledger.json',{'reads':reads,'controls':controls,'phase_bytes':dict(usage),'cumulative_bytes':result['cumulative_bytes'],'each_original_once':len(reads)==len({r['path']for r in reads}),'runtime_library_IO':'not OS physical meter; explicit task result/control files counted','new_part_buffers_persisted':True})
  print(json.dumps(result,ensure_ascii=False),flush=True)
 sys.exit(exitcode)
if __name__=='__main__':main()
