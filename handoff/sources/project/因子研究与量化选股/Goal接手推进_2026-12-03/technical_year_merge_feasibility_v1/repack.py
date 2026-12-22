"""Use existing native Book.pack/read_committed on verified C140 staging, no factor math."""
from pathlib import Path
from hashlib import sha256
from collections import Counter
import sys,json,resource,importlib.util
H=Path(__file__).resolve().parent;G=H.parent;PIPE=G.parent/'本地自动流水线_2026-12-03';CODEC=G.parent/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/C_技术265列式有界对照入口_v140/codec.py'
def pin(p):
 p=Path(p).resolve();b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=sha256(b).hexdigest())
def checked(r):assert pin(r['path'])==r;return Path(r['path'])
def doc(r):return json.loads(checked(r).read_bytes())
def load(p,n):
 s=importlib.util.spec_from_file_location(n,p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m
def allocation(refs):
 logical=blocks=0;seen=set()
 for r in refs:
  st=Path(r['path']).stat();logical+=st.st_size
  if(st.st_dev,st.st_ino)not in seen:seen.add((st.st_dev,st.st_ino));blocks+=st.st_blocks*512
 return dict(logical=logical,attributed_allocated=blocks,unique_inodes=len(seen),paths=len(refs))
def main():
 name=sys.argv[1];source=json.loads((H/(name+'.RESULT.json')).read_bytes());assert source['differences']==0;year=doc(source['commit']);codec=load(CODEC,'_original_C140_for_compact_repack');sys.path.insert(0,str(PIPE/'technical_adapter/price265_full_native_adapter_v1'));sys.path.insert(0,str(PIPE/'tech265_capacity_checkpoint_wire_v2'));from wire_book import WireBook;import compact
 tables,window=codec.verify_payload(year,256<<20);signatures={tuple(r[k]for k in codec.KEY):(r['status'],codec.raw_payload(r))for r in codec.decode(tables,window)};packed=WireBook(codec).pack(dict(tables));root=Path(source['commit']['path']).parents[1]/'native_compact_archive';root.mkdir();refs={k:codec.write_parquet(root/(k+'.parquet'),t)for k,t in packed.items()};assert sum(r['bytes']for r in refs.values())<256<<20
 commit=dict(archive_kind='BOUNDED_EXISTING_ACCEPTED_OUTPUT_NATIVE_COMPACT_GROUP_NOT_ANNUAL_RUN',input=source['commit'],window=year['window'],keys=source['keys'],canonical=source['canonical'],states=source['states'],tables=refs,old_source_pins=source['original_source_pins_preserved'],source_block_geometry_preserved_in_old_pins_not_replaced=True,effects=False);cp=root/'COMMIT.json'
 with cp.open('x')as f:json.dump(commit,f,indent=2)
 seen=set();digest=sha256();states=Counter()
 def visit(row):
  key=tuple(row[k]for k in codec.KEY);assert key not in seen and (row['status'],codec.raw_payload(row))==signatures[key];seen.add(key);digest.update(codec.fiscal.line(row));states[row['status']]+=1
 keys,actual=compact.read_committed(codec,commit,root,WireBook(codec),window,absorb=True,visit=visit);assert seen==keys==set(signatures)and dict(states)==actual==source['states']and digest.hexdigest()==source['canonical'];peak=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin'else 1024);assert peak<=1<<30
 for ref in source['original_source_pins_preserved']:checked(ref)
 result=dict(status='EXISTING_NATIVE_BOOK_GROUP_REPACK_AND_ORIGINAL_READ_COMMITTED_FULL_CANONICAL_RAWBITS_PASSED',case=name,keys=len(keys),old_native_tables=source['old_tables'],intermediate_C140_tables=source['new_tables'],new_native_compact_tables=allocation(list(refs.values())),new_compact_commit=pin(cp),original_compact_reader_compatible=True,original_annual_fourday_schedule_resume_compatible=False,resume_limitation='Group archive retains source block geometry in lineage; normalannual64block COMMIT/READY schedule unchanged, archive needs explicit read adoption rather than replacing blocks',differences=0,states=dict(states),peak_rss=peak,factor_calls=0,new_quote_reads=0,old_file_changes=0,effects=False)
 with(H/(name+'.REPACK_RESULT.json')).open('x')as f:json.dump(result,f,indent=2)
 print(json.dumps(result))
if __name__=='__main__':main()
