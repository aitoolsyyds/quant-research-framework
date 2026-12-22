"""Only explicit Zstd level keyword on original write_parquet, original compact full readback."""
from pathlib import Path
from collections import Counter
from hashlib import sha256
import ast,json,sys,resource,importlib.util,gc
H=Path(__file__).resolve().parent;G=H.parent;PIPE=G.parent/'本地自动流水线_2026-12-03';CODEC=G.parent/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/C_技术265列式有界对照入口_v140/codec.py'
def pin(p):
 p=Path(p).resolve();b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=sha256(b).hexdigest())
def checked(ref):assert pin(ref['path'])==ref,'SOURCE_OR_OUTPUT_PAYLOAD_DRIFT';return Path(ref['path'])
def doc(ref):return json.loads(checked(ref).read_bytes())
def load(p,n):
 s=importlib.util.spec_from_file_location(n,p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m
def allocation(refs):
 seen=set();total=logical=0
 for r in refs:
  s=Path(r['path']).stat();logical+=s.st_size
  if(s.st_dev,s.st_ino)not in seen:seen.add((s.st_dev,s.st_ino));total+=s.st_blocks*512
 return dict(logical=logical,attributed_allocated=total,inodes=len(seen),paths=len(refs),apfs_extents_not_measured=True)
def peak():return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin'else 1024)
def writer(codec,level):
 raw=CODEC.read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef)and n.name=='write_parquet');code=ast.get_source_segment(raw,node);old="compression='zstd',use_dictionary=True";new="compression='zstd',compression_level=ZSTD_LEVEL,use_dictionary=True";assert code.count(old)==1;modified=code.replace(old,new);assert modified.replace(new,old)==code;ns=codec.write_parquet.__globals__|dict(ZSTD_LEVEL=level);exec(compile(modified,str(CODEC)+':compression_level_only','exec'),ns);return ns['write_parquet']
def main():
 name,level=sys.argv[1:];level=int(level);assert level in [9,15];plan=json.loads((H/'PLAN.json').read_bytes());case=next(c for c in plan['cases']if c['name']==name);codec=load(CODEC,'_original_C140_zstd_reencode');sys.path.insert(0,str(PIPE/'technical_adapter/price265_full_native_adapter_v1'));sys.path.insert(0,str(PIPE/'tech265_capacity_checkpoint_wire_v2'));from wire_book import WireBook;import compact
 import pyarrow as pa,pyarrow.parquet as pq
 pa.set_cpu_count(2);pa.set_io_thread_count(2);write=writer(codec,level)
 for source_ref in case['accepted_source_metadata_pins']:checked(source_ref)
 if 'source_acceptance'in case:checked(case['source_acceptance'])
 checked(case['source_native_ready']);checked(case['window']);window=codec.Window(codec.table_from_pin(case['window'],'window',16<<20));book=WireBook(codec);oldrefs=[];newrefs=[];keys=set();states=Counter();records=[];out=H/'outputs'/name/f'level_{level}';out.mkdir(parents=True)
 for ref in case['commits']:
  old=doc(ref);folder=out/Path(ref['path']).parent.name;folder.mkdir();tabs={};refs={};raw_expected={};compression=[]
  for kind,r in old['tables'].items():
   checked(r);oldrefs.append(r);reader=pq.ParquetFile(r['path'],pre_buffer=False);tabs[kind]=reader.read(use_threads=False);reader.close();refs[kind]=write(folder/(kind+'.parquet'),tabs[kind]);reader=pq.ParquetFile(refs[kind]['path'],pre_buffer=False);back=reader.read(use_threads=False);assert back.equals(tabs[kind],check_metadata=True),'FULL_ARROW_TABLE_SCHEMA_DICTIONARY_VALUES_NULL_EQUAL';compression.extend(reader.metadata.row_group(i).column(k).compression for i in range(reader.num_row_groups)for k in range(reader.metadata.row_group(i).num_columns));reader.close()
  assert set(compression)<={'ZSTD'}
  for f in tabs['facts'].to_pylist():raw_expected[tuple(f[k]for k in codec.KEY)]=(f['status'],(f['raw_tag'],f['raw_bits'],f['raw_integer']))
  del tabs,back;gc.collect();commit=old|dict(tables=refs);commit_path=folder/'COMMIT.json'
  with commit_path.open('x')as f:json.dump(commit,f,indent=2)
  seen=set()
  def visit(row):
   key=tuple(row[k]for k in codec.KEY);assert key not in seen and key not in keys and (row['status'],codec.raw_payload(row))==raw_expected[key];seen.add(key);keys.add(key);states[row['status']]+=1
   if case['namespace']==2:assert row['source_namespace_id']==2 and row['input_namespace_profile']and row['source_role_audit_sha256']
  actual,_=compact.read_committed(codec,commit,folder,book,window,absorb=True,visit=visit);assert actual==set(raw_expected)and len(seen)==old['keys'];newrefs.extend(refs.values());records.append(dict(old_commit=ref,new_commit=pin(commit_path),keys=old['keys'],canonical=old['canonical'],states=old['states'],table_schema_values_metadata_equal=True));assert peak()<=1<<30
 assert len(keys)==case['keys']
 for ref in oldrefs+[case['window'],case['source_native_ready'],*case['commits']]:checked(ref)
 result=dict(status='EXPLICIT_ZSTD_LEVEL_ORIGINAL_PARQUET_WRITER_AND_COMPACT_FULL_READBACK_PASSED',case=name,level=level,keys=len(keys),blocks=len(records),old=allocation(oldrefs),new=allocation(newrefs),states=dict(states),differences=0,records=records,window=case['window'],original_schema_dictionary_statistics_rowgroup_unmodified=True,original_compact_reader_compatible=True,original_fourday_block_geometry_preserved=True,compression_changes_bytes_and_sha_old_unchanged=True,peak_rss=peak(),actual_library_version=pa.__version__,benchmark_runs=0,factor_calls=0,new_quote_reads=0,old_payload_changes=0,effects=False)
 with(H/(name+f'.level{level}.RESULT.json')).open('x')as f:json.dump(result,f,indent=2)
 print(json.dumps({k:v for k,v in result.items()if k not in ['records','window']}))
if __name__=='__main__':main()
