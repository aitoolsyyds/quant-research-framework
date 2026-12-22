"""A47 REAL adapter: accepted D28 block consumer + V2 math, one buffer/source file."""
from beta_imports import *
import json,os,time,hashlib,resource,traceback,gzip,csv,io,shutil
from collections import OrderedDict,Counter
from datetime import datetime
import pyarrow as pa,pyarrow.parquet as pq
import numpy as np
CAP=536870912;RSS=1073741824
PINS={}
def dump(path,x):
 path=Path(path);b=(json.dumps(x,ensure_ascii=False,default=str,indent=2)+'\n').encode();tmp=path.with_suffix(path.suffix+'.tmp');tmp.write_bytes(b);tmp.replace(path);PINS[str(path)]=dict(path=str(path),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def rss():return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
class MemoryReader:
 def __init__(self,buffers,expected,namespace):self.buffers=buffers;self.cache=OrderedDict();self.read_RG=set();self.expected=expected;self.namespace=namespace
 def batches(self,path,rgs):
  if path not in self.cache:
   self.cache[path]=pq.ParquetFile(pa.BufferReader(self.buffers[path]));
   if len(self.cache)>4:self.cache.popitem(last=False)
  self.cache.move_to_end(path);pf=self.cache[path]
  for rg in rgs:
   assert(path,rg)not in self.read_RG,'NO_DUPLICATE_RG_DECODE';self.read_RG.add((path,rg))
  # Decodes all requested RGs once, preserving their declared partition ordering.
  for batch in pf.iter_batches(batch_size=8192,row_groups=rgs,columns=list(self.expected),use_threads=False):
   self.namespace.update(batch.column(batch.schema.get_field_index('permaticker')).unique().to_pylist());yield batch

def main():
 assert not(Q/'STARTED.json').exists(),'NO_BLIND_REPLAY_USE_COMMITTED_MONTHS_AND_REQUEST_REMAINING_IO'
 assert shutil.disk_usage(Q).free>2*1024**3
 assert json.loads((Q/'public_checks.json').read_text())['status'].startswith('PASS')
 planraw=(P/'A_REAL月龄FAMBeta三项接入_v46/beta_exact_reuse_plan.json').read_bytes();plan=json.loads(planraw)
 dump(Q/'owned_current_plan.json',plan)
 assert len(plan['reference_files'])==576 and len(plan['target_files'])==64 and not plan['current_source_stat_drift']
 # Actual original Stage5 role check, not a stub or historical receipt alone.
 v=json.loads((P/'A_市场历史共享输入_v16/contract.json').read_text());saved=sys.path[:];sys.path.insert(0,str(Path(v['stage5_reader']).parent));m=load('A47_stage5_guard',v['stage5_reader']);g=m.Stage5Reader.__new__(m.Stage5Reader);g._guard=None;identity=g.guard_identity();decision=g.read_for_use('OSAP:2026.10:BetaTailRisk','daily_ret',purpose='stage6_numeric_validation',**identity,binding={'fields':['stocks.closeadj','stocks.date']},stage5_approval=v['stage5_approval']);assert decision.allowed
 from dataclasses import asdict
 dump(Q/'actual_stage5_role.json',asdict(decision));sys.path[:]=saved
 pa.set_cpu_count(2);pa.set_io_thread_count(2);used=110144;readledger=[];buffers={};start=time.monotonic();tail={};checkpoints=[];targetdone=[];native=set()
 def read(pin,role):
  nonlocal used
  path=Path(pin['path']);s=path.stat();assert s.st_size==pin['bytes']
  if 'mtime_ns'in pin:assert s.st_mtime_ns==pin['mtime_ns']
  if used+s.st_size>CAP:raise ValueError('NUMERIC_CAP_BEFORE_OPEN')
  b=path.read_bytes();used+=len(b);h=hashlib.sha256(b).hexdigest();assert h==pin['sha256'];assert(path.stat().st_size,path.stat().st_mtime_ns)==(s.st_size,s.st_mtime_ns)
  readledger.append(dict(path=str(path),bytes=len(b),sha256=h,role=role,opens=1));return b
 def observe(event,_):
  if rss()>RSS:raise MemoryError('RSS1GiB_LIMIT:'+event)
 dump(Q/'STARTED.json',dict(PID=os.getpid(),started_at=time.time(),origin='REAL',plan_sha256=hashlib.sha256(planraw).hexdigest(),numericcap=CAP));print('START',os.getpid(),flush=True)
 try:
  calendar=read(plan['calendar_input'],'REFERENCE_CALENDAR');cal=list(csv.DictReader(io.StringIO(gzip.decompress(calendar).decode('utf-8-sig'))));clock=datetime.fromisoformat(plan['clock']);months=sorted(plan['months']);clocks=N.month_clocks(cal,months,clock)
  parts=[]
  for x in plan['reference_files']:
   bucket=int(x['key'].split('_')[1]);assert Path(x['source_reference']['path']).stem==f'bucket_{bucket:02}'
   parts.append(dict(x,bucket=bucket,partitions=x['row_groups']));index,files=BC.make_index(parts);blocks=BC.blocks(index,max_months=12)
  for i,p in enumerate(plan['reference_files']):
   buffers[p['path']]=read(p,'EXACT_REFERENCE_SPOOL');observe('source_buffer_loaded',None)
   if i%32==0 or i==575:print('BUFFER',i+1,'/576','bytes',used,'RSS',rss(),flush=True)
  reader=MemoryReader(buffers,plan['schema'],native);(Q/'months').mkdir()
  for i,block in enumerate(blocks):
   z=BC.consume_block(index,files,block['months'],clocks,reader,observer=observe)
   for month,one in z.items():
    assert one['population_rows']==plan['months'][month]
    # Threshold order statistic and every source partition locator remain explicit.
    n=one.get('valid_rows',0);one['lower_order_index']=int(np.floor((n-1)*.05))if n else None;one['origin']='REAL';one['source_projection_version']='D27_COMMITTED_V16_ENUM_REFERENCE';one['input_source_version']='V16_FIXED_SNAPSHOT_DAILY_PRICEINDEX';one['unit']='MEAN_LOG_TAIL_RATIO';dump(Q/'months'/f'{month}.json',one);tail[month]=one
   checkpoints.append(dict(block=i,months=block['months'],complete=True,decoded_RG_count=len(reader.read_RG),source_payload_bytes=used,RSS_bytes=rss()));dump(Q/'month_checkpoint.json',checkpoints);dump(Q/'output_pins_checkpoint.json',list(PINS.values()));print('MONTH_BLOCK',i+1,'/',len(blocks),'last',block['months'][-1],'decodedRG',len(reader.read_RG),'RSS',rss(),flush=True)
  assert len(native)==16969;assert len(reader.read_RG)==plan['RGs'];dump(Q/'reference_complete.json',dict(rows=sum(t['population_rows']for t in tail.values()),classes=len(native),months=len(tail),RGs=len(reader.read_RG),source_file_opens=576,source_each_buffer_once=True,original_V16_parent_opens=0,raw_or_original_RG_opens=0))
  # Release the 464MB source buffers before target regression.
  reader.cache.clear();buffers.clear();del reader
  qualification=json.loads((P/'A_REAL月龄FAMBeta三项接入_v46/qualification_context.json').read_text());targets=set(qualification['members']);assert len(targets)==2590;output=[];outset=set();(Q/'target_parts').mkdir()
  for i,p in enumerate(plan['target_files']):
   b=read(p,'A46_PREPARED_LAST120_TARGET');t=pq.read_table(pa.BufferReader(b));rows=t.to_pylist();by={}
   for ordinal,r in enumerate(rows):
    n=r['permaticker']
    if n not in targets:continue
    r.update(v16_bucket=p['bucket'],v16_file_ordinal=ordinal);by.setdefault(n,[]).append(r)
   result=[]
   for n,history in sorted(by.items()):
    assert n not in outset;outset.add(n);history.sort(key=lambda r:r['month'])
    z=N.beta_window(history,tail,clocks,accepted_v16_rules=True)if history[-1]['month']=='2020-12'else dict(value=None,status='NO_OBSERVED_TARGET_MONTH')
    z.update(permaticker=n,security_id='SHARADAR:'+str(n),source_id=plan['source_id'],source_version='9f053398c4995651d822e90d81526d0644c6f3e5',project_version=plan['project_version'],origin='REAL',period='202012',signal_available_at=plan['clock'],unit='PRICE_INDEX_RETURN_PER_TAIL_EXPOSURE',available_at=None,published_at=None,qualification_sha256=hashlib.sha256((json.dumps(qualification,sort_keys=True)).encode()).hexdigest(),target_input_locator=dict(path=p['path'],sha256=p['sha256'],permaticker=n,monthly_rows=len(history)),native_market='FULL_16969_NATIVE_QUALITY_CONDITIONED_NOT_CRSP_OR_WEALTH')
    result.append(z)
   dump(Q/'target_parts'/f'bucket_{i:02}.json',result);output.extend(result);targetdone.append(dict(bucket=i,rows=len(result),cumulative_read_bytes=used));dump(Q/'target_checkpoint.json',targetdone);observe('target_bucket',None)
   print('TARGET',i+1,'/64','keys',len(output),'RSS',rss(),flush=True);del t,rows,by,result,b
  for n in sorted(targets-outset):output.append(dict(permaticker=n,security_id='SHARADAR:'+str(n),source_id=plan['source_id'],source_version='9f053398c4995651d822e90d81526d0644c6f3e5',project_version=plan['project_version'],origin='REAL',period='202012',signal_available_at=plan['clock'],value=None,status='NO_OBSERVED_TARGET_HISTORY',unit='PRICE_INDEX_RETURN_PER_TAIL_EXPOSURE',available_at=None,published_at=None))
  assert len(output)==2590 and{r['permaticker']for r in output}==targets
  # Compact unified handoff; details already committed bytarget part, not duplicated.
  compact=[{k:r.get(k)for k in ['source_id','source_version','project_version','permaticker','security_id','origin','period','unit','value','status','signal_available_at','available_at','published_at','latest_required_assumed_at','window_observed_rows','pairs','intercept']}for r in output];dump(Q/'beta_REAL.json',compact)
  result=dict(status='COMPLETE_REAL_BETA_WAIT_INDEPENDENT_ACCEPTANCE',PID=os.getpid(),exit_code=0,seconds=time.monotonic()-start,RSS_bytes=rss(),numeric_read_bytes=used,numeric_cap=CAP,reference_file_opens=576,reference_RG_decodes=plan['RGs'],target_file_opens=64,output_keys=2590,finite=sum(x['value']is not None for x in output),states=dict(Counter(x['status']for x in output)),source_original_bytes=0,old_beta_or_tail_outputs_read=0,effects=0,source_projection_prior_status='PENDING_SCOPE_QA_INHERITED_NOT_ALL_VALUES_INDEPENDENTLY_VERIFIED')
  outbytes=sum(x.stat().st_size for x in Q.rglob('*')if x.is_file());result['output_bytes_before_final_metadata']=outbytes
  if outbytes>134217728:raise ValueError('OUTPUT128MiB_LIMIT')
  dump(Q/'numeric_read_ledger.json',readledger);dump(Q/'run_result.json',result);dump(Q/'output_pins.json',list(PINS.values()));print('COMPLETE',json.dumps(result),flush=True)
 except BaseException as e:
  dump(Q/'FAILED_RETAINED.json',dict(error=repr(e),traceback=traceback.format_exc(),PID=os.getpid(),numeric_bytes=used,source_buffer_count=len(buffers),completed_months=len(tail),completed_target_parts=len(targetdone),RSS_bytes=rss(),automatic_replay=False,recovery='keep committed permonth/targetpart outputs; any remaining source openings require revised exact remaining read budget, never restart all computations blindly'))
  dump(Q/'numeric_read_ledger.json',readledger);dump(Q/'output_pins_partial.json',list(PINS.values()));raise
if __name__=='__main__':main()
