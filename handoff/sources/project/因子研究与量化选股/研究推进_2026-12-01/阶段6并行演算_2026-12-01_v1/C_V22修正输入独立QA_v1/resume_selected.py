"""Exact root-scoped V22 selected-cache reader; no original source payloads."""
from pathlib import Path
import json,hashlib,sys,importlib.util,datetime,os,collections,resource,gc
from unittest.mock import patch
import pyarrow as pa,pyarrow.parquet as pq,pyarrow.ipc as ipc
sys.dont_write_bytecode=True
H=Path(__file__).resolve().parent;D=H.parent/'D_收入研发共享输入_v22';B=H.parents[2];ROOT=B.parent;CTL=B/'中控/新中控接手_2026-12-01'
def load(p):return json.loads(p.read_text())
def pin(p):return dict(path=str(p),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
def save(n,x):(H/n).parent.mkdir(parents=True,exist_ok=True);(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
def mod(name,p):
 s=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m

def main():
 assert not(H/'selected_pass_result.json').exists(),'COMPLETED_NO_REPLAY: frozen evidence only'
 assert (H/'started.json').exists(),'requires failed attempt checkpoints'
 authpath=CTL/'收入研发V22修正输入独立验收中控派工_v1.json';auth=load(authpath)
 assert auth['status']=='CONTROLLER_AUTHORIZE_C_INDEPENDENT_V22_1_SELECTED_INPUT_QA_ONLY'
 for key in ['D_READY','D_manifest','active_consumer','input_contract','C_preparation_scope']:assert pin(Path(auth[key]['path']))==auth[key]
 ready=load(D/'READY.json');assert ready['manifest']==auth['D_manifest'];manifest=load(D/'manifest.json');byfile={str(Path(x['path']).resolve()):x for x in manifest['files']};assert len(byfile)==397
 payload={p:x for p,x in byfile.items()if Path(p).suffix=='.parquet'and (Path(p).parent.name in ['facts','quality']or Path(p).name in ['qualification_reference.parquet','identity_context_overlay.parquet'])}
 assert len(payload)==356 and sum(x['bytes']for x in payload.values())==19739947
 assert sum(x['bytes']for x in payload.values())<=auth['budgets']['selected_payload_byte_cap']
 for p,x in byfile.items():assert Path(p).stat().st_size==x['bytes']
 for p,x in byfile.items():
  if Path(p).suffix=='.py':assert pin(Path(p))==x
 before=[pin(authpath),pin(D/'READY.json'),pin(D/'manifest.json'),pin(D/'input_contract.json'),pin(D/'active_input.py'),pin(D/'signed_input_gate.py'),pin(D/'asof_input.py')]
 save('resume_started.json',dict(pid=os.getpid(),at_utc=datetime.datetime.now(datetime.timezone.utc).isoformat(),authorization=pin(authpath),metadata_before=before,payload_disk_open_max=1))
 events=[];original_bytes=Path.read_bytes;original_table=pq.read_table
 def prohibit(p,*a,**kw):
  if str(p.resolve())in payload:raise AssertionError('PAYLOAD_BEFORE_GATE')
  return original_bytes(p,*a,**kw)
 sys.path.insert(0,str(D));gate=mod('signed_input_gate',D/'signed_input_gate.py');contract=load(D/'input_contract.json')
 with patch.object(Path,'read_bytes',prohibit),patch.object(pq,'read_table',lambda *a,**k:(_ for _ in ()).throw(AssertionError('DECODE_BEFORE_GATE'))):
  decision=gate.require(contract);events.append(dict(event='REAL_ORIGINAL_AND_ADOPTED_GUARDS_PASSED',at_utc=datetime.datetime.now(datetime.timezone.utc).isoformat()))
 save('guard_before_body.json',dict(rootQA=pin(authpath),decision=decision,events=events,payload_hash_open_decode_attempts=0))
 active=mod('C_v22_active',D/'active_input.py');pa.set_cpu_count(2);pa.set_io_thread_count(2);opened={};rawfacts={};totalbytes=0;trace=[];new_disk_bytes=0;checkpoint_reuses=0;oldtrace={x['path']:x for x in load(H/'read_progress.json')['trace']}
 def read_once(source,*a,**kw):
  nonlocal totalbytes,new_disk_bytes,checkpoint_reuses
  p=Path(source).resolve();key=str(p);assert key in payload,'SOURCE_NOT_IN_EXACT_QA_PAYLOAD_SET';assert key not in opened,'PAYLOAD_REOPEN'
  st=p.stat();opened[key]=1;x=payload[key]
  cp=H/'checkpoints'/p.relative_to(D);cp=cp.with_suffix('.arrow')
  if key in oldtrace:
   assert cp.exists();table=ipc.open_file(cp).read_all();totalbytes+=x['bytes'];checkpoint_reuses+=1
   frows=oldtrace[key]['RGs'];event=dict(oldtrace[key],this_invocation_D_disk_opens=0,source='C_SAVED_CHECKPOINT_FROM_ATTEMPT1')
  else:
   data=original_bytes(p);new_disk_bytes+=len(data);totalbytes+=len(data);assert len(data)==x['bytes']and hashlib.sha256(data).hexdigest()==x['sha256']
   f=pq.ParquetFile(pa.BufferReader(data));frows=f.metadata.num_row_groups;table=original_table(pa.BufferReader(data),*a,**kw)
   cp.parent.mkdir(parents=True,exist_ok=True)
   with pa.OSFile(str(cp),'wb')as sink:
    with ipc.new_file(sink,table.schema)as writer:writer.write_table(table)
   event=dict(path=key,bytes=len(data),sha256=x['sha256'],decoded_rows=len(table),RGs=frows,columns=table.column_names,checkpoint=str(cp),disk_opens=1,this_invocation_D_disk_opens=1,source='NEWLY_READ_SELECTED_D_PAYLOAD')
  assert(p.stat().st_size,p.stat().st_mtime_ns)==(st.st_size,st.st_mtime_ns)
  trace.append(event)
  save('resume_progress.json',dict(payload_files=len(opened),payload_bytes=totalbytes,new_D_disk_bytes=new_disk_bytes,checkpoint_reuses=checkpoint_reuses,last_file=key,trace=trace))
  if p.parent.name=='facts':rawfacts[int(p.stem)]=table
  return table
 # Full qualification denominator, no retained values outside summaries/sets.
 counts={};sets={};eligible_union=set();reference_union=set();current=set();rows_count=0
 with patch.object(pq,'read_table',read_once):
  table=pq.read_table(D/'qualification_reference.parquet')
  for batch in table.to_batches(max_chunksize=4096):
   for r in batch.to_pylist():
    month=int(r['score_month']);pid=int(r['permaticker']);assert month in contract['months']and r['security_id']=='SHARADAR:'+str(pid)
    counts.setdefault(month,collections.Counter());sets.setdefault(month,set());assert pid not in sets[month];sets[month].add(pid);rows_count+=1
    counts[month]['rows']+=1;counts[month]['eligible']+=r['eligible']is True;counts[month]['unknown']+=r['eligibility_unknown']is True
    for f in ['venue_has_paired_history_events','unconditional_current_exchange_backfill']:counts[month][f+':'+str(r[f])]+=1
    counts[month]['reason:'+str(r['eligibility_reason'])]+=1;counts[month]['basis:'+str(r['venue_evidence_basis'])]+=1
    if r['eligible']or r['eligibility_unknown']:reference_union.add(pid)
    if r['eligible']:
     eligible_union.add(pid)
     if month==202012:current.add(pid)
  assert rows_count==378936 and len(sets)==18 and all(len(v)==21052 for v in sets.values())and all(v==next(iter(sets.values()))for v in sets.values())
  save('qualification_check.json',dict(status='PASS_COMPLETE18_BY21052_KEYS',rows=rows_count,months={str(k):dict(v)for k,v in counts.items()},namespace_size=21052,eligible_union=sorted(eligible_union),reference_eligible_or_unknown_union=sorted(reference_union),current_eligible=sorted(current),all18_namespace_sets_identical=True))
  del table;gc.collect()
  globalord=set();partchecks=[];identity=collections.Counter();fields=collections.Counter();numrows=0;resolved=set()
  for view in active.iter_input_parts():
   part=view['source_part_index'];facts=view['facts'];q=view['quality'];raw=rawfacts.pop(part);col=facts.schema.get_field_index('identity_resolution')
   assert facts.remove_column(col).equals(raw.remove_column(col)),'OVERLAY_CHANGED_VALUES_OR_TIME_OR_ORDINAL'
   assert facts.column_names==raw.column_names and facts['parquet_physical_ordinal'].equals(q['parquet_physical_ordinal'])
   for r,qq in zip(facts.to_pylist(),q.to_pylist()):
    oid=r['parquet_physical_ordinal'];assert type(oid)is int and 0<=oid<3240442 and oid not in globalord;globalord.add(oid);numrows+=1
    assert r['dimension']=='ARY'and r['source_part_index']==part
    identity[r['identity_resolution']]+=1
    if r['identity_resolution']=='DIRECT_UNIQUE_NATIVE_TICKER':
     assert type(r['native_security_id'])is int and r['resolved_security_id']=='SHARADAR:'+str(r['native_security_id']);resolved.add(r['native_security_id']);assert r['native_security_id']in reference_union
    for f in ['revenue','revenueusd','rnd']:
     enum=qq[f];domain=qq['domain__'+f];assert type(enum)is int and type(domain)is int
     fields[f+':enum'+str(enum)]+=1;fields[f+':domain'+str(domain)]+=1
     if r[f]is None:assert enum in [1,2,3]or enum>=4;fields[f+':NULL']+=1
     else:assert r[f].is_finite();fields[f+':zero']+=r[f]==0
   partchecks.append(dict(source_part_index=part,rows=len(facts),numeric_time_ordinal_all_other_columns_equal=True,quality_ordinals_equal=True))
   print('PART',part,'ROWS',numrows,flush=True)if part%32==0 else None
  assert len(partchecks)==177 and numrows==50872 and len(globalord)==50872
  assert identity['DIRECT_UNIQUE_NATIVE_TICKER']==50820 and sum(v for k,v in identity.items()if k!='DIRECT_UNIQUE_NATIVE_TICKER')==52
 assert len(opened)==356 and totalbytes==19739947 and not rawfacts
 assert before==[pin(Path(p['path']))for p in before]
 save('selected_pass_result.json',dict(status='PASS_SELECTED_PAYLOAD_ONE_DISK_PASS',pid=os.getpid(),payloads=356,bytes=totalbytes,trace=trace,facts_rows=50872,quality_rows=50872,identity_active_counts=dict(identity),field_QA_counts=dict(fields),partchecks=partchecks,all_nonidentity_columns_unchanged=True,global_fact_quality_ordinals_unique=True,historical_not_current_resolved_classes=len((resolved&eligible_union)-current),unknown_reference_or_nontarget_resolved_classes=len(resolved-current),checkpoint_reuses=checkpoint_reuses,new_D_disk_bytes=new_disk_bytes,cumulative_D_disk_bytes=totalbytes,resolved_native_classes=len(resolved),source_original_reads=0,metadata_after_equal=True,peak_RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss))
 print('PASS_SELECTED356_19739947B_50872ROWS',resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,flush=True)
if __name__=='__main__':main()
