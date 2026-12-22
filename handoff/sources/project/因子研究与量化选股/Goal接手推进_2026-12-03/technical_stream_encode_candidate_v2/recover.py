"""True316-row original-vs-stream storage replay; no factor runtime/pool or production write."""
from pathlib import Path
from hashlib import sha256
import gzip,importlib.util,json,os,sys,shutil
from stream_encode import consume_encode,closure,pin,daily_class
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent;BASE=GOAL.parent;PIPE=BASE/'本地自动流水线_2026-12-03';NUM=BASE/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1';BASELINE=GOAL/'technical_stream_encode_candidate_v1'
def doc(p):return json.loads(Path(p).read_bytes())
def checked(ref):assert pin(ref['path'])==ref,'SOURCE_PIN_DRIFT';return Path(ref['path'])
def save(p,x):
 with p.open('x')as f:json.dump(x,f,ensure_ascii=False,indent=2);f.write('\n')
 return pin(p)
def main():
 assert len(sys.argv)==3 and sys.argv[1]in['stream']and sys.argv[2]=='true316.storage';kind=sys.argv[1];plan=doc(HERE/'PLAN.json')
 for ref in plan['source_pins']+doc(HERE/'CODE_RELEASE.json')['pins']:checked(ref)
 source=checked(plan['source']);expect=plan['expected'];closure(plan['source'],expect)
 sys.path.insert(0,str(GOAL/'technical_27_2024_memory_candidate_v1'));import observe
 sys.path.insert(0,str(PIPE/'technical_adapter/price265_full_native_adapter_v1'));sys.path.insert(0,str(PIPE/'tech265_capacity_checkpoint_wire_v2'));import compact;from wire_book import WireBook
 path=NUM/'C_技术265列式有界对照入口_v140/codec.py';sp=importlib.util.spec_from_file_location('_stream_original_codec',path);c=importlib.util.module_from_spec(sp);sp.loader.exec_module(c);c.pa.set_cpu_count(2);c.pa.set_io_thread_count(2)
 monitor=observe.Monitor(HERE/(kind+'.stages.jsonl'),collect=False);monitor.event('before_load')
 rows=[]
 with gzip.open(source,'rb')as f:
  for line in f:rows.append(json.loads(line))
 del line
 keys={tuple(r[k]for k in c.KEY)for r in rows};assert len(rows)==len(keys)==316;monitor.event('all316_original_rows_loaded',dict(rows=rows))
 window=c.Window(c.table_from_pin(plan['window'],'window',16<<20));book=WireBook(c);out=HERE/kind;out.mkdir();(out/'encoded').mkdir();(out/'compact').mkdir()
 if kind=='baseline':
  monitor.event('before_original_encode',dict(rows=rows));tables,canonical=c.encode(rows,window)
 else:
  previous=doc(BASELINE/'BASELINE_RESULT.json');exit=doc(BASELINE/'native/true316.storage/baseline.exit.json');assert exit['native_exit']==0 and exit['source']=='OWN_SUBPROCESS_WAIT' and previous['pid']==exit['pid']
  tables,canonical,newkeys=consume_encode(c,rows,window,plan['source'],expect,observe=lambda stage,value:monitor.event(stage,dict(rows=value)));assert newkeys==keys and rows==[]
 assert canonical==expect['canonical'];monitor.event('after_original_encode',dict(rows=rows))
 encoded={name:c.write_parquet(out/'encoded'/(name+'.parquet'),t)for name,t in tables.items()}
 if kind=='stream':
  for name,ref in encoded.items():
   need_schema=tables[name].schema.equals(c.SCHEMAS[name],check_metadata=True);assert need_schema,'ORIGINAL_IN_MEMORY_TYPED_SCHEMA'
   actual=c.pq.read_table(ref['path'],use_threads=False);old=c.pq.read_table(BASELINE/'baseline/encoded'/(name+'.parquet'),use_threads=False)
   assert actual.equals(old,check_metadata=True),'ALL_ENCODED_ARROW_VALUES_SCHEMA_ORDER_EQUAL_SAME_PARQUET_PROTOCOL';del actual,old
 monitor.event('before_original_pack',dict(rows=rows,book=book));packed=book.pack(tables);monitor.event('after_original_pack',dict(rows=rows,book=book))
 refs={name:c.write_parquet(out/'compact'/(name+'.parquet'),t)for name,t in packed.items()}
 if kind=='stream':
  for name,ref in refs.items():
   actual=c.pq.read_table(ref['path'],use_threads=False);old=c.pq.read_table(BASELINE/'baseline/compact'/(name+'.parquet'),use_threads=False)
   assert actual.equals(old,check_metadata=True),'ALL_COMPACT_ARROW_AND_BOOK_IDS_EQUAL_SAME_PARQUET_PROTOCOL';del actual,old
 del packed,tables
 # Cold original-contract readback verifies full canonical/rawbits/NULL/ns/window restoration.
 sys.path.insert(0,str(GOAL/'technical_daily_compact_assembly_candidate_v4'));from bounded_reader import Reader
 states=plan['states'];commit=dict(tables=refs,keys=316,canonical=canonical,states=states);read=Reader(compact);bit_hash=sha256();wire_hash=sha256();seen=set()
 def visit(row):
  key=tuple(row[k]for k in c.KEY);assert key not in seen;seen.add(key);wire_hash.update(c.fiscal.line(row));bit_hash.update(c.wire([list(key),row['status'],c.raw_payload(row)]))
 readkeys,readstates=read(c,commit,out/'compact',WireBook(c),window,absorb=True,visit=visit);assert readkeys==seen==keys and readstates==states and wire_hash.hexdigest()==canonical
 if kind=='stream':assert previous['rawbits_hash']==bit_hash.hexdigest()
 result=dict(status='ORIGINAL316_STORAGE_BASELINE0'if kind=='baseline'else'ORIGINAL316_STREAM_ENCODE_FULL_ARROW_BOOK_AND_READBACK_EQUAL',pid=os.getpid(),source=plan['source'],canonical=canonical,keys=316,states=states,rows_retained_after_encode=len(rows),rawbits_hash=bit_hash.hexdigest(),encoded=encoded,compact=refs,whole128MiB_readback=read.events,numerical_runtime_pool_loaded=False,new_factor_calls=0,producer_memory_solved=False)
 if kind=='stream':
  failures=[]
  for label,ref in [('missing',plan['source']|dict(path=str(HERE/'absent.gz'))),('truncated',plan['source']|dict(path=str(HERE/'truncated.gz')))]:
   if label=='truncated':Path(ref['path']).write_bytes(source.read_bytes()[:-8]);ref=pin(ref['path'])
   dummy=[dict(zip(c.KEY,key))for key in sorted(keys)]
   try:consume_encode(c,dummy,window,ref,expect)
   except Exception as e:failures.append(dict(case=label,error=type(e).__name__,list_preserved=len(dummy)==316))
   else:raise AssertionError('BAD_SPOOL_RETURNED_TABLES')
  # CorrectCRC but reordered first two lines: original canonical closure must reject.
  with gzip.open(source,'rb')as f:
   first=f.readline();second=f.readline();bad=HERE/'unsorted.gz'
   with gzip.open(bad,'wb')as target:
    target.write(second);target.write(first);shutil.copyfileobj(f,target,1<<20)
  del first,second
  dummy=[dict(zip(c.KEY,key))for key in sorted(keys)]
  try:consume_encode(c,dummy,window,pin(bad),expect)
  except Exception as e:failures.append(dict(case='sorted_drift',error=type(e).__name__,list_preserved=len(dummy)==316))
  else:raise AssertionError('SORT_DRIFT_RETURNED_TABLES')
  assert len(failures)==3 and all(x['list_preserved']for x in failures)
  # Even a recomputed wrong-order manifest cannot bypass the generator's key ordering.
  hh=sha256()
  with gzip.open(bad,'rb')as f:
   for block in iter(lambda:f.read(1<<20),b''):hh.update(block)
  dummy=[dict(zip(c.KEY,key))for key in sorted(keys)]
  try:consume_encode(c,dummy,window,pin(bad),expect|dict(canonical=hh.hexdigest()))
  except AssertionError as e:
   assert str(e)=='SPOOL_SORTED_KEYS';failures.append(dict(case='validCRC_redeclared_hash_still_unsorted',error=str(e),no_tables_returned=True))
  else:raise AssertionError('SORTED_GENERATOR_ASSERTION_MISSING')
  result['invalid_spool_no_tables_returned']=failures
  # Exercise the exact future daily.add boundary, including saved n and last-row del.
  from assembly import CompactDays
  Trial=daily_class(CompactDays);trial=Trial(c,WireBook(c),window,HERE/'daily_class_spool')
  trial_rows=[]
  with gzip.open(source,'rb')as f:
   for line in f:trial_rows.append(json.loads(line))
  del line
  added=trial.add(trial_rows);assert trial_rows==[] and added['keys']==316 and added['day_canonical']==canonical
  compact_tables=trial.parts['2024-12-31']
  for name,table in compact_tables.items():
   old=c.pq.read_table(BASELINE/'baseline/compact'/(name+'.parquet'),use_threads=False);assert table.equals(old,check_metadata=True),'EXACT_FUTURE_DAILY_ADD_COMPACT_TABLES';del old
  result['actual_daily_add_consumed_list_and_all7tables_equal']=True
 checked(plan['source']);save(HERE/('BASELINE_RESULT.json'if kind=='baseline'else'STREAM_RESULT.json'),result);print(json.dumps({k:result[k]for k in ['status','pid','keys','canonical','rows_retained_after_encode','rawbits_hash','new_factor_calls']},ensure_ascii=False))
if __name__=='__main__':main()
