"""Single-pass accepted monthly64 REAL supply; no Beta daily payload or effects."""
from pathlib import Path
from datetime import datetime
import json,os,time,hashlib,resource,io,sys,traceback,shutil
from collections import Counter
import pyarrow as pa,pyarrow.parquet as pq
from real_context import compute,K,VERSION,module
Q=Path(__file__).resolve().parent;P=Q.parent

def dump(name,x):(Q/name).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
def main():
 assert not(Q/'run_started.json').exists(),'NO_AUTOMATIC_SOURCE_REPLAY'
 p=json.loads((Q/'age_fam_input_plan.json').read_text());assert shutil.disk_usage(Q).free>2*1024**3
 # Actual original Stage5 use guard; no metadata-only record substituted for a call.
 v=json.loads((P/'A_市场历史共享输入_v16/contract.json').read_text());saved=sys.path[:];sys.path.insert(0,str(Path(v['stage5_reader']).parent));m=module('A46_stage5_guard_only',v['stage5_reader']);guard=m.Stage5Reader.__new__(m.Stage5Reader);guard._guard=None;identity=guard.guard_identity();dec=[]
 from dataclasses import asdict
 for sid,role,fields in v['original_qualifications']:
  if sid not in p['source_ids']:continue
  d=guard.read_for_use(sid,role,purpose='stage6_numeric_validation',**identity,binding={'fields':fields},stage5_approval=v['stage5_approval']);assert d.allowed;dec.append(asdict(d))
 sys.path[:]=saved;assert len(dec)==2;dump('stage5_actual_qualifications.json',dec)
 assert json.loads((Q/'artificial_checks.json').read_text())['status'].startswith('PASS')
 pa.set_cpu_count(2);pa.set_io_thread_count(2);beg=time.monotonic();ioledger=[];used=0;checkpoint=[];contexts=[];namespace={};historystats=[]
 def read(pin,role):
  nonlocal used
  path=Path(pin['path']);s=path.stat();assert s.st_size==pin['bytes']
  if 'mtime_ns'in pin:assert s.st_mtime_ns==pin['mtime_ns']
  if used+s.st_size>p['payload_cap']:raise ValueError('MONTHLY_CUMULATIVE_CAP_BEFORE_OPEN')
  b=path.read_bytes();used+=len(b);assert hashlib.sha256(b).hexdigest()==pin.get('sha256',pin.get('existing_checksum'))
  assert(path.stat().st_size,path.stat().st_mtime_ns)==(s.st_size,s.st_mtime_ns);ioledger.append(dict(path=str(path),bytes=len(b),sha256=hashlib.sha256(b).hexdigest(),role=role,opens=1));return b
 dump('run_started.json',dict(PID=os.getpid(),at=time.time(),entry=VERSION));print('START',os.getpid(),flush=True)
 try:
  raw=read(p['target_pool'],'TARGET_ELIGIBILITY');pool=pq.read_table(pa.BufferReader(raw),columns=['permaticker'],use_threads=False);targets=pool['permaticker'].to_pylist();assert len(targets)==len(set(targets))==2590;targetset=set(targets);selected=targetset|{107345,108317,108939};clock=datetime.fromisoformat(p['decision_at']);out=Q/'prepared';out.mkdir();poolpin={'path':p['target_pool']['path'],'sha256':p['target_pool']['sha256'],'rank_reference_at':p['decision_at'],'output_eligibility_at':p['decision_at'],'members':targets};dump('qualification_context.json',poolpin)
  for part in p['monthly_parts']:
   raw=read(part,'MONTHLY_SHARED_INPUT');pf=pq.ParquetFile(pa.BufferReader(raw));assert pf.num_row_groups==1;tab=pf.read_row_group(0,columns=part['columns'],use_threads=False);assert len(tab)==part['rows'];rows=tab.to_pylist();by={};keep=[];origin={}
   for i,r in enumerate(rows):
    n=r['permaticker'];month=r['month'];state=namespace.setdefault(n,{'last_month':None,'count':0,'origin':r['vendor_history_origin'],'left_censored':r['vendor_left_censored']})
    if state['last_month']is not None:assert month>state['last_month']
    state['count']+=1;assert r['vendor_observed_month_count']==state['count'];assert r['vendor_history_origin']==state['origin']and r['vendor_left_censored']==state['left_censored'];state['last_month']=month
    if n in selected:
     by.setdefault(n,[]).append(i)
     if '2020-07'<=month<='2020-12':
      r.update(v16_locator=dict(kind='REAL_MONTHLY_V16',bucket=part['bucket'],file_ordinal=i,source_path=part['path'],source_sha256=part['existing_checksum']));contexts.append(r)
   # Keep actual observed rows, NULLs still rows; truncate to last120 BEFORE any validity filtering.
   for n,ix in by.items():keep.extend(ix[-120:]);historystats.append(dict(permaticker=n,observed_rows=len(ix),kept_last120=len(ix[-120:]),earliest_kept_month=rows[ix[-120:][0]]['month'],last_month=rows[ix[-1]]['month']))
   history=tab.take(pa.array(sorted(keep),type=pa.int64()));dest=out/f'target_history_{part["bucket"]:02}.parquet';pq.write_table(history,dest,compression='zstd');encoded=dest.read_bytes();pin=dict(path=str(dest),bytes=len(encoded),sha256=hashlib.sha256(encoded).hexdigest(),rows=len(history),bucket=part['bucket'],original_monthly_source=part['path'],source_sha256=part['existing_checksum'],selected_schema=str(history.schema),retained_NULL_before_pair_filter=True)
   checkpoint.append(pin);dump('checkpoint.json',dict(status='PARTIAL',parts=checkpoint,payload_bytes=used));print('MONTH',part['bucket'],'/63','bytes',used,'context',len(contexts),flush=True)
   del tab,rows,raw,pf,history
  assert len(namespace)==16969;dump('namespace_observation_certificate.json',dict(classes=len(namespace),source_rows=sum(x['count']for x in namespace.values()),target_members=len(targets),target_history=historystats,complete_scan_all64=True,counts_checked_against_actual_observed_months=True,source_boundary='1997-12-31, not IPO',month_gaps_not_filled=True))
  ages,fam=compute(contexts,targets,p['month'],clock,poolpin|{'members':'qualification_context.json'});diag,_=compute([r for r in contexts if r['permaticker']in [107345,108317,108939]],[107345,108317,108939],p['month'],clock,{'scope':'FIXED3_NOT_FAM_REFERENCE'})
  assert len(ages)==len(fam)==2590;assert {r['permaticker']for r in ages}=={r['permaticker']for r in fam}==targetset
  # Persist actual supply context once, rather than borrowing old calculated outputs.
  pq.write_table(pa.Table.from_pylist(contexts),out/'age_fam_context_REAL.parquet',compression='zstd')
  for name,data in [('age_REAL.json',ages),('fam_REAL.json',fam),('age_fixed3_REAL.json',diag)]:dump(name,data)
  manifest=dict(status='GENERATED_REAL_AGE_FAM_SHARED_SUPPLY_WAIT_INDEPENDENT_ACCEPTANCE',origin='REAL',adapter_version=VERSION,month=p['month'],clock=p['decision_at'],targets=2590,namespace_classes=16969,monthly_parts=checkpoint,context_path=str(out/'age_fam_context_REAL.parquet'),source_version='9f053398c4995651d822e90d81526d0644c6f3e5',project_versions=p['project_versions'],Beta_payload_read=False,Beta_calculated=False,actual_published_at=None,actual_available_at=None,assumed_model_only=True)
  dump('prepared_supply_manifest.json',manifest);dump('monthly_read_ledger.json',ioledger)
  rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss;outbytes=sum(x.stat().st_size for x in Q.rglob('*')if x.is_file());assert rss<p['RSS_cap'];assert outbytes<p['output_cap'];assert used<p['payload_cap']
  result=dict(status='COMPLETE_REAL_AGE_FAM_WAIT_INDEPENDENT_ACCEPTANCE',PID=os.getpid(),exit_code=0,seconds=time.monotonic()-beg,RSS_bytes=rss,payload_source_bytes=used,payload_cap=p['payload_cap'],monthly_source_opens=64,monthly_RG_each_max=1,monthly_rows=sum(x['count']for x in namespace.values()),namespace=16969,output_targets=2590,age_states=dict(Counter(x['status']for x in ages)),fam_states=dict(Counter(x['status']for x in fam)),context_rows=len(contexts),output_bytes=outbytes,Beta_payload_bytes=0,original_source_bytes=0,effects=0)
  dump('run_result.json',result);print('COMPLETE',json.dumps(result),flush=True)
 except BaseException as e:
  dump('FAILED_RETAINED.json',dict(error=repr(e),traceback=traceback.format_exc(),PID=os.getpid(),payload_bytes=used,committed_parts=len(checkpoint),source_opens=len(ioledger)));dump('monthly_read_ledger.json',ioledger);raise
if __name__=='__main__':main()
