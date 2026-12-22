"""Bounded accepted-output conversion only, never numerical factor production."""
from pathlib import Path
from collections import Counter
import hashlib,importlib.util,json,resource,sys
from assembly import CompactDays
from bounded_reader import Reader
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent;BASE=GOAL.parent;PIPE=BASE/'本地自动流水线_2026-12-03';NUM=BASE/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
def pin(p):
 b=Path(p).read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def checked(ref):
 assert pin(Path(ref['path']))==ref,'SOURCE_PIN_DRIFT';return Path(ref['path'])
def doc(ref):return json.loads(checked(ref).read_bytes())
def save(p,x):
 with p.open('x')as f:json.dump(x,f,ensure_ascii=False,indent=2);f.write('\n')
 return pin(p)
def main():
 plan=json.loads((HERE/'PLAN.json').read_bytes())
 for ref in json.loads((HERE/'CODE_RELEASE.json').read_bytes())['pins']+plan['source_pins']:checked(ref)
 sys.path.insert(0,str(PIPE/'technical_adapter/price265_full_native_adapter_v1'));sys.path.insert(0,str(PIPE/'tech265_capacity_checkpoint_wire_v2'));import compact;from wire_book import WireBook
 source=NUM/'C_技术265列式有界对照入口_v140/codec.py';sp=importlib.util.spec_from_file_location('_original_dayassembly_codec',source);codec=importlib.util.module_from_spec(sp);sp.loader.exec_module(codec);codec.pa.set_cpu_count(2);codec.pa.set_io_thread_count(2)
 root=HERE/'converted';root.mkdir();reports=[]
 for case in plan['cases']:
  commit=doc(case['commit']);window=codec.Window(codec.table_from_pin(commit['window'],'window',16<<20));source_folder=Path(case['commit']['path']).parent
  byday={};expected={};states=Counter()
  def old_visit(row):
   key=tuple(row[k]for k in codec.KEY);expected[key]=(codec.fiscal.line(row),codec.raw_payload(row));byday.setdefault(row['period_id'],[]).append(row);states[row['status']]+=1
  oldkeys,_=compact.read_committed(codec,commit,source_folder,WireBook(codec),window,absorb=True,visit=old_visit)
  assert len(byday)==case['days'],'EXACT2_OR4DAY_CASE'
  out=root/case['name'];out.mkdir();assembler=CompactDays(codec,WireBook(codec),window,out/'canonical_spool');daily=[]
  for day in sorted(byday,reverse=True):
   rows=byday.pop(day);daily.append(assembler.add(rows));del rows
  tables,valuehash,keys=assembler.finish();assert valuehash==commit['canonical'] and keys==oldkeys,'ORIGINAL_BLOCK_HASH_AND_KEYS'
  refs={name:codec.write_parquet(out/(name+'.parquet'),table)for name,table in tables.items()};del tables
  candidate=commit|dict(tables=refs)
  # Exact reference admission for the same reconstructed full original Arrow.
  actual_tables={name:codec.pq.read_table(ref['path'],use_threads=False)for name,ref in refs.items()}
  original_book=WireBook(codec);original_book.import_assets(actual_tables['shared'].to_pylist());expanded=original_book.expand(dict(actual_tables));original_logical=sum(t.nbytes for t in expanded.values())+window.arrow_bytes;del expanded,actual_tables,original_book
  reader=Reader(compact)
  # Original publication path uses absorb=False and the active producer Book.
  publication_keys,publication_states=reader(codec,candidate,out,assembler.book,window,absorb=False)
  cref=save(out/'COMMIT.json',candidate);seen=set()
  def verify(row):
   key=tuple(row[k]for k in codec.KEY);assert key not in seen and(codec.fiscal.line(row),codec.raw_payload(row))==expected[key],'ORIGINAL_FULL_METADATA_BITS_NULL_PATH_CERT_EXACT';seen.add(key)
   if case['namespace']==2:assert row['source_namespace_id']==2 and row['input_namespace_profile'],'NS2_ROLE_METADATA'
  newkeys,newstates=reader(codec,candidate,out,WireBook(codec),window,absorb=True,visit=verify)
  assert all(e['full_expanded_arrow_bytes']==original_logical for e in reader.events),'EXACT_ORIGINAL_WHOLE_ARROW_NBYTES'
  assert publication_keys==newkeys and publication_states==newstates,'PUBLICATION_AND_RECOVERY_READER_IDENTICAL'
  cleanup=assembler.cleanup_published(out,candidate,newkeys,newstates);save(out/'SPOOL_CLEANUP.json',cleanup)
  assert newkeys==oldkeys==seen and newstates==dict(states),'EXACT_FULL_ORIGINAL_READBACK'
  for ref in [case['commit'],commit['window'],*commit['tables'].values()]:checked(ref)
  reports.append(dict(case=case['name'],keys=len(keys),days=len(daily),canonical=valuehash,daily=daily,commit=cref,source_unchanged=True,differences=0,all_key_full_wire_comparison=True,independent_factor_math=False,reader_admissions=reader.events,original_full_expanded_arrow_bytes=original_logical,spool_cleanup=cleanup))
 peak=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin'else 1024);assert peak<1<<30,'CONVERSION1GIB'
 from reader_fixtures import run as run_fixtures
 fixtures=run_fixtures(HERE/'reader_fixtures',codec,compact,WireBook)
 result=dict(reader_fixtures=fixtures,status='EXISTING2_4DAY_CONVERSION_ORIGINAL_READER_CANONICAL_RAWBITS_FULL_METADATA_EQUAL',reports=reports,peak_process_rss=peak,factor_calls=0,new_factor_keys=0,real_firstblock_run=False,formal_credit=0)
 save(HERE/'CONVERSION_RESULT.json',result);print(json.dumps(result,ensure_ascii=False))
if __name__=='__main__':main()
