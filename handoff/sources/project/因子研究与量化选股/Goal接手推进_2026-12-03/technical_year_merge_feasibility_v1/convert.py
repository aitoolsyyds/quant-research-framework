"""Original compact.Book→C140 publish/verify/resume. Bounded existing results only."""
from pathlib import Path
from hashlib import sha256
from collections import Counter
import json,sys,os,gc,resource,importlib.util,shutil
H=Path(__file__).resolve().parent;G=H.parent;PIPE=G.parent/'本地自动流水线_2026-12-03';CODEC=G.parent/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/C_技术265列式有界对照入口_v140/codec.py'
def pin(p):
 p=Path(p).resolve();b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=sha256(b).hexdigest())
def checked(ref):assert pin(ref['path'])==ref,'OLD_OR_NEW_CONTENT_DRIFT';return Path(ref['path'])
def doc(ref):return json.loads(checked(ref).read_bytes())
def load(p,n):
 s=importlib.util.spec_from_file_location(n,p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m
def rss():return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin'else 1024)
def guard():assert rss()<=1<<30,'ORIGINAL1GIB_BUDGET'
def allocated(refs):
 seen=set();total=logical=0
 for r in refs:
  st=Path(r['path']).stat();logical+=st.st_size
  if(st.st_dev,st.st_ino)not in seen:seen.add((st.st_dev,st.st_ino));total+=st.st_blocks*512
 return dict(logical=logical,attributed_allocated=total,unique_inodes=len(seen),paths=len(refs),apfs_extent_sharing_unmeasured=True)
def main():
 case=next(c for c in json.loads((H/'PLAN.json').read_bytes())['cases']if c['name']==sys.argv[1]);assert not(H/(case['name']+'.RESULT.json')).exists(),'NO_CONVERSION_OVERWRITE';checked(case['source_acceptance']);checked(case['source_native_ready']);codec=load(CODEC,'_original_C140_year_codec');sys.path.insert(0,str(PIPE/'technical_adapter/price265_full_native_adapter_v1'));sys.path.insert(0,str(PIPE/'tech265_capacity_checkpoint_wire_v2'));from wire_book import WireBook
 import pyarrow as pa,pyarrow.parquet as pq
 pa.set_cpu_count(2);pa.set_io_thread_count(2);oldrefs=[r for ref in case['commits']for r in doc(ref)['tables'].values()];oldpins={r['path']:r for r in oldrefs+[case['window'],case['source_native_ready'],case['source_acceptance'],*case['commits']]};book=WireBook(codec);window=codec.Window(codec.table_from_pin(case['window'],'window',16<<20));rawsignatures={};old_states=Counter();whole=sha256();keys=set();count=0
 def source_rows():
  nonlocal count
  for commitref in case['commits']:
   commit=doc(commitref);assert commit['window']==case['window'];tabs={}
   for name,ref in commit['tables'].items():
    checked(ref);reader=pq.ParquetFile(ref['path'],pre_buffer=False);tabs[name]=reader.read(use_threads=False);reader.close()
   book.import_assets(tabs['shared'].to_pylist());expanded=book.expand(dict(tabs));local=sha256();n=0
   for row in codec.decode(expanded,window):
    key=tuple(row[k]for k in codec.KEY);assert key not in keys;keys.add(key);local.update(codec.fiscal.line(row));whole.update(codec.fiscal.line(row));rawsignatures[key]=(row['status'],codec.raw_payload(row));old_states[row['status']]+=1;n+=1;count+=1
    if case['namespace']==2:assert row['source_namespace_id']==2 and row['input_namespace_profile']and row['source_role_audit_sha256']
    yield row
   assert n==commit['keys']and local.hexdigest()==commit['canonical'],'ORIGINAL_FULL_BLOCK_CANONICAL';del tabs,expanded;guard()
 root=H/'outputs'/case['name'];root.mkdir(parents=True);window_path=root/'coordinate_window.parquet';shutil.copyfile(checked(case['window']),window_path);newwindow=pin(window_path);authority=dict(kind='BOUNDED_EXISTING_ACCEPTED_COMPACT_OUTPUT_FORMAT_TRANSFORM',case=case,window=newwindow,old_window=case['window'],no_factor_calls=True);folder=root/case['year'];observations=[]
 published_obj=codec.publish_year(folder,case['year'],source_rows(),newwindow,authority,256<<20,locators=window,observe=lambda e:(observations.append(e),guard()));published=pin(folder/'COMMIT.json');assert published_obj==doc(published);assert count==len(keys)==case['keys'];commit=doc(published);assert commit['canonical']==whole.hexdigest()and commit['keys']==case['keys'];del book;gc.collect();guard()
 # Both original verification and recovery APIs, no custom substitute.
 restored=codec.resume_year(folder,authority=authority,window_pin=newwindow,cap=256<<20);tables,loc=codec.verify_payload(restored,256<<20);seen=set();states=Counter();digest=sha256()
 for row in codec.decode(tables,loc):
  key=tuple(row[k]for k in codec.KEY);assert key not in seen and key in keys and (row['status'],codec.raw_payload(row))==rawsignatures[key],'EXACT_TYPED_RAW_BITS_INT_NULL';seen.add(key);states[row['status']]+=1;digest.update(codec.fiscal.line(row))
 assert seen==keys and states==old_states and digest.hexdigest()==whole.hexdigest(),'COMPLETE_CANONICAL_FIELD_ORDER_AND_STATUS_CLOSURE'
 # Native compact reader is intentionally NOT compatible with raw C140-year table schema.
 try:WireBook(codec).expand(dict(tables))
 except KeyError as exc:native_reader_compatibility=dict(compatible=False,reason='Original Book.expand expects evidence_refs/path_refs/shared; C140 year publishes evidence/paths',missing=str(exc))
 else:raise AssertionError('FORMAT_DIFFERENCE_MUST_NOT_BE_HIDDEN')
 for ref in oldpins.values():checked(ref)
 refs=list(restored['tables'].values());result=dict(status='BOUNDED_COMPACT_TO_ORIGINAL_C140_YEAR_FULL_CANONICAL_RAWBITS_NAMESPACE_WINDOW_RESUME_VERIFIED',case=case['name'],keys=len(seen),scope_is_partial_native=True,new_formal_credit=0,old_tables=allocated(oldrefs),new_tables=allocated(refs),new_archive_all=allocated(refs+[published,newwindow]),copied_window=dict(old=case['window'],new=newwindow,same_inode=Path(case['window']['path']).stat().st_ino==window_path.stat().st_ino,incremental_payload_allocation=window_path.stat().st_blocks*512),commit=published,canonical=digest.hexdigest(),states=dict(states),differences=0,original_source_pins_preserved=list(oldpins.values()),original_publish_verify_resume=True,native_annual_restore=native_reader_compatibility,peak_rss=rss(),events=observations,performance_benchmark_runs=0,factor_calls=0,new_quote_reads=0,old_file_changes=0,effects=False)
 with(H/(case['name']+'.RESULT.json')).open('x')as f:json.dump(result,f,indent=2)
 print(json.dumps({k:v for k,v in result.items()if k not in ['original_source_pins_preserved','events','copied_window','case','commit']}))
if __name__=='__main__':main()
