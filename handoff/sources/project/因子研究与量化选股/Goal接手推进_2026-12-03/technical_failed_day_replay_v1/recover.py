"""Failed computed-row spool validation/replay only; no numerical factor route."""
from pathlib import Path
from collections import Counter
import gzip,hashlib,importlib.util,json,os,sys,math,gc
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent;BASE=GOAL.parent;PIPE=BASE/'本地自动流水线_2026-12-03';NUM=BASE/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
def pin(p):
 p=Path(p);assert p.name!='dependency_windows.json';b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def checked(ref):assert pin(ref['path'])==ref,'PIN_DRIFT';return Path(ref['path'])
def doc(p):return json.loads(Path(p).read_bytes())
def save(p,x):
 with Path(p).open('x')as f:json.dump(x,f,ensure_ascii=False,indent=2);f.write('\n')
 return pin(p)
def module(path,name):
 sp=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(sp);sys.modules[name]=m;sp.loader.exec_module(m);return m
def setup():
 plan=doc(HERE/'PLAN.json')
 for ref in plan['source_pins']+doc(HERE/'CODE_RELEASE.json')['pins']:checked(ref)
 c=module(NUM/'C_技术265列式有界对照入口_v140/codec.py','_original_failed_row_codec');c.pa.set_cpu_count(2);c.pa.set_io_thread_count(2)
 return plan,c

def validate(plan,c):
 source=checked(plan['spool']);st=source.stat();before=(st.st_dev,st.st_ino,st.st_size,st.st_mtime_ns);root=doc(checked(plan['root_stream_readback']))
 catalog=doc(checked(plan['catalog']));core=module(NUM/'C_技术265六日固定参考边界修复_v127/calibrate.py','_original_metadata_validator')
 previous=None;seen=set();hash_rows=hashlib.sha256();states=Counter();fields=Counter();certs=[];evidence=[];line_sizes=[];top=[];total=0
 with gzip.open(source,'rb')as stream:
  for line in stream:
   assert line.endswith(b'\n'),'COMPLETE_CANONICAL_LINE';row=json.loads(line)
   assert c.fiscal.line(row)==line,'EXACT_CANONICAL_FULL_JSON_ENVELOPE'
   key=tuple(row[k]for k in c.KEY);assert previous is None or previous<key,'SORTED_UNIQUE_KEYS';previous=key;seen.add(key)
   assert key[0]=='2024-12-31'and key[1]=='SHARADAR:109467';core.validate_rows([row],catalog,{})
   assert row['origin']=='REAL'and row['native_security_id']==109467 and row['actual_available_at']is row['actual_published_at']is None
   if 'source_namespace_id'in row:assert row['source_namespace_id']==1
   for k in c.KEY+c.CLOCK:assert k in row,'ORIGINAL_REQUIRED_KEY_CLOCK_FIELDS'
   fields.update(row.keys());states[row['status']]+=1;cert=len(c.wire(row['certificate']))if row.get('certificate')is not None else 0;ev=len(c.wire(c.exact_fields(row,c.EVIDENCE)));certs.append(cert);evidence.append(ev);line_sizes.append(len(line));top.append(dict(key=list(key),certificate_bytes=cert,evidence_bytes=ev,canonical_line_bytes=len(line)));total+=len(line);hash_rows.update(line)
   del row,line
 catalog_keys={(s['source_id'],comp)for s in catalog['sources']for comp in s['components']};assert len(catalog_keys)==316 and seen=={('2024-12-31','SHARADAR:109467',s,k)for s,k in catalog_keys}
 assert len(seen)==root['line_count']==316 and total==root['uncompressed_bytes'] and hash_rows.hexdigest()==root['uncompressed_sha256']
 after=source.stat();assert before==(after.st_dev,after.st_ino,after.st_size,after.st_mtime_ns)and pin(source)==plan['spool']
 def dist(v):
  z=sorted(v);return dict(sum=sum(v),max=max(v),p50=z[len(z)//2],p95=z[int((len(z)-1)*.95)],nonnull_count=sum(n>0 for n in v))
 return dict(status='FAILED_SPOOL_COMPLETE316_CANONICAL_METADATA_AND_CRC_VALID_NOT_FACTOR_ACCEPTANCE',pid=os.getpid(),source=plan['spool'],rows=316,canonical=hash_rows.hexdigest(),uncompressed_bytes=total,states=dict(states),field_presence=dict(fields),certificate_bytes=dist(certs),evidence_bytes=dist(evidence),line_bytes=dist(line_sizes),top_certificate_rows=sorted(top,key=lambda x:x['certificate_bytes'],reverse=True)[:12],source_unchanged=True,factor_calls=0,numeric_independent_QA=False)

def replay(plan,c):
 acceptance=doc(HERE/'VALIDATION_RESULT.json');assert acceptance['rows']==316 and acceptance['source']==plan['spool']
 exit=doc(HERE/'native/failed.day.spool/validate.exit.json');assert exit['source']=='OWN_SUBPROCESS_WAIT'and exit['native_exit']==0 and exit['reason']is None and exit['pid']==acceptance['pid']
 sys.path.insert(0,str(GOAL/'technical_27_2024_memory_candidate_v1'));import observe
 sys.path.insert(0,str(PIPE/'technical_adapter/price265_full_native_adapter_v1'));sys.path.insert(0,str(PIPE/'tech265_capacity_checkpoint_wire_v2'));from wire_book import WireBook
 monitor=observe.Monitor(HERE/'REPLAY_STAGES.jsonl',collect=False);monitor.event('before_row_load')
 rows=[]
 with gzip.open(checked(plan['spool']),'rb')as stream:
  for line in stream:rows.append(json.loads(line))
 del line
 assert len(rows)==316;monitor.event('all316_rows_loaded',dict(rows=rows))
 window=c.Window(c.table_from_pin(plan['window'],'window',16<<20));book=WireBook(c)
 monitor.event('before_original_encode',dict(rows=rows,book=book));tables,canonical=c.encode(rows,window)
 monitor.event('after_original_encode',dict(rows=rows,book=book));save(HERE/'ENCODE_RESULT.json',dict(canonical=canonical,original_spool_canonical=acceptance['canonical'],equal=canonical==acceptance['canonical'],table_nbytes={k:t.nbytes for k,t in tables.items()}));assert canonical==acceptance['canonical']
 monitor.event('before_original_pack',dict(rows=rows,book=book));compact=book.pack(tables)
 monitor.event('after_original_pack',dict(rows=rows,book=book));assert len(rows)==316
 return dict(status='ORIGINAL_ENCODE_AND_WIREBOOK_PACK_BASELINE_REPLAY0_NOT_FACTOR',pid=os.getpid(),source=plan['spool'],canonical=canonical,keys=316,compact_nbytes={k:t.nbytes for k,t in compact.items()},book_items=len(book.items),book_wire_bytes=sum(len(v[1])for v in book.items.values()),retained_original_rows=316,numerical_runtime_or_pool_loaded=False,phase_is_not_full_producer_memory_claim=True,factor_calls=0,new_factor_keys=0)

def main():
 assert len(sys.argv)==3 and sys.argv[1]in['validate','replay']and sys.argv[2]=='failed.day.spool','EXACT_PHASE';kind=sys.argv[1];plan,c=setup();result=globals()[kind](plan,c);save(HERE/('VALIDATION_RESULT.json'if kind=='validate'else'REPLAY_RESULT.json'),result);print(json.dumps(result,ensure_ascii=False))
if __name__=='__main__':main()
