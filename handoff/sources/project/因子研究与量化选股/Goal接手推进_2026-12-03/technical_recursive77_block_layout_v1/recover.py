"""Original codec/CompactDays index rebase, one year Book, accepted cold inputs only."""
from pathlib import Path
from collections import Counter
import sys,json,os,ast,inspect,hashlib,importlib.util,textwrap
H=Path(__file__).resolve().parent;G=H.parent;V=G/'technical_recursive77_metadata_container_v1';sys.path.insert(0,str(V));import container as C

def load(path,name):
 s=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m
def save(path,value):
 with Path(path).open('x')as f:json.dump(value,f,ensure_ascii=False,indent=2)
 return C.pin(path)
def finish_function(original,lines):
 source=textwrap.dedent(inspect.getsource(original));old="with gzip.open(self.spool/(day+'.jsonl.gz'),'rb') as z:\n            for line in z:canonical.update(line)";new="for line in SOURCE_LINES(day):canonical.update(line)";assert source.count(old)==1;changed=source.replace(old,new);assert ast.dump(ast.parse(changed.replace(new,old)))==ast.dump(ast.parse(source));ns=original.__globals__|dict(SOURCE_LINES=lines);exec(compile(changed,str(G/'technical_daily_compact_assembly_candidate_v4/assembly.py')+':source_stream_not_spool','exec'),ns);return ns['finish']

def main():
 assert sys.argv[1:]==['pack','two_recursive_fragments']
 for ref in json.loads((H/'RELEASE.json').read_text())['pins']:C.checked(ref)
 plan=json.loads((H/'PLAN.json').read_text());qa=load(G/'technical_27_2024_firstblock_qa_v1/qa.py','_block_layout_original_qa');entry,compact,base,core,c,catalog,checker,proof=qa.metadata_dependencies();sys.path.insert(0,str(G/'technical_daily_compact_assembly_candidate_v4'));sys.path.insert(0,str(G.parent/'本地自动流水线_2026-12-03/tech265_capacity_checkpoint_wire_v2'));from bounded_reader import Reader;from wire_book import WireBook;from assembly import CompactDays
 window=c.Window(c.table_from_pin(plan['window'],'window',16<<20));yearbook=WireBook(c);coldyear=WireBook(c);results=[];totalkeys=set();original_table_bytes=0;new_table_bytes=0
 class Source:
  def __init__(self,ref):
   self.result=json.loads(C.checked(ref).read_text());self.groups=[];self.book=WireBook(c);self.reader=Reader(compact);seen=set()
   for item in self.result['groups']:
    cm=json.loads(C.checked(item['commit']).read_text());assert cm['window']==plan['window'];self.groups.append((item['commit'],cm));self.reader(c,cm,Path(item['commit']['path']).parent,self.book,window,absorb=True,visit=lambda row:seen.add(tuple(row[k]for k in c.KEY)))
   assert len(seen)==self.result['keys'];self.keys=seen
  def rows(self,day):
   for ref,cm in sorted((x for x in self.groups if x[1]['source_group']['day']==day),key=lambda x:x[1]['source_group']['source_id']):
    rows=[];self.reader(c,cm,Path(ref['path']).parent,self.book,window,absorb=False,visit=rows.append)
    yield from sorted(rows,key=lambda row:tuple(row[k]for k in c.KEY))
 for block in plan['blocks']:
  src=Source(block['storage']);dates=sorted({k[0]for k in src.keys});assert len(dates)in[3,4]and len(src.keys)==107*len(dates);prior_ids=set(yearbook.items)
  class Days:pass
  days=Days();days.codec=c;days.book=yearbook;days.window=window;days.parts={};days.keys=set();days.canonical=None
  def lines(day):
   for row in src.rows(day):yield c.fiscal.line(row)
  # Same original encode and Book.pack calls, streaming one source at a time; no new numeric kernel.
  for day in reversed(dates):
   seen=set()
   def records():
    previous=None
    for row in src.rows(day):
     key=tuple(row[k]for k in c.KEY);assert key[0]==day and key not in seen and(previous is None or previous<key);previous=key;seen.add(key);core.validate_rows([row],catalog,{});yield row
   tables,digest=c.encode(records(),window);assert len(seen)==107 and not seen&days.keys;days.keys.update(seen);days.parts[day]=yearbook.pack(tables)
  packed,digest,keys=finish_function(CompactDays.finish,lines)(days);assert keys==src.keys and not keys&totalkeys;totalkeys|=keys
  external=0
  for raw in packed['evidence_refs']['wire'].to_pylist():
   value,seed,certs=json.loads(raw);external+=int(seed in prior_ids)if seed is not None else 0;external+=sum(link[0]in prior_ids for link in certs.values())
  external+=sum(json.loads(raw)[0]in prior_ids for raw in packed['path_refs']['wire'].to_pylist())
  out=H/block['id'];out.mkdir();refs={name:c.write_parquet(out/(name+'.parquet'),table)for name,table in packed.items()};states=dict(Counter(packed['facts']['status'].to_pylist()));shared_rows=packed['shared'].num_rows;del packed,tables
  cm=dict(keys=len(keys),canonical=digest,states=states,tables=refs,window=plan['window'],source_storage=block['storage'],layout='ORIGINAL7TABLES_RECURSIVE_FRAGMENT_YEAR_BOOK_CHAIN_V1',asset_parent_commits=[x['commit']for x in results]);commit=save(out/'COMMIT.json',cm)
  expected=(c.fiscal.line(row)for d in dates for row in src.rows(d));seen=set();rawbits=hashlib.sha256()
  def visit(row):
   assert c.fiscal.line(row)==next(expected),'ORIGINAL_COLD_SOURCE_BYTES';key=tuple(row[k]for k in c.KEY);assert key not in seen;seen.add(key);core.validate_rows([row],catalog,{});rawbits.update(c.wire([list(key),row['status'],c.raw_payload(row)]))
  reader=Reader(compact);reader(c,cm,out,coldyear,window,absorb=True,visit=visit);assert next(expected,None)is None and seen==src.keys
  missing_parent_rejected=None
  if prior_ids and external:
   try:Reader(compact)(c,cm,out,WireBook(c),window,absorb=True)
   except ValueError as e:assert 'TYPED_NATIVE_ASSET_REFERENCE'in str(e);missing_parent_rejected=True
   else:raise AssertionError('MISSING_PRIOR_YEAR_ASSET_CHAIN_NOT_REJECTED')
  before=sum(sum(r['bytes']for r in old['tables'].values())for _,old in src.groups);after=sum(r['bytes']for r in refs.values());original_table_bytes+=before;new_table_bytes+=after
  results.append(dict(id=block['id'],keys=len(keys),dates=dates,commit=commit,original_group_count=len(src.groups),original_table_files=7*len(src.groups),new_table_files=7,original_table_bytes=before,new_table_bytes=after,asset_pool_items=len(yearbook.items),new_shared_assets=shared_rows,prior_assets_referenced=external,missing_parent_rejected=missing_parent_rejected,rawbits_sha256=rawbits.hexdigest(),original_reader_event=reader.events[-1],row_bytes_equal=True));del src,reader,days
 assert len(totalkeys)==749 and results[1]['prior_assets_referenced']>0 and results[1]['missing_parent_rejected']is True
 save(H/'RESULT.json',dict(status='TWO_ACCEPTED_RECURSIVE_FRAGMENTS749_ORIGINAL_SCHEMA_BOOK_REUSE_AND_COLD_ROW_BYTES_PASSED_NOT_YEAR',pid=os.getpid(),blocks=results,keys=749,original_table_bytes=original_table_bytes,new_table_bytes=new_table_bytes,saved_table_bytes=original_table_bytes-new_table_bytes,old_table_files=3773,new_table_files=14,old_files_deleted=False,required_disk_canonical_spool=0,year_capacity_proved=False,not_two_full265_blocks=True,formula_calls=0,original_numeric_samples=0,formal_credit=0));print(json.dumps(dict(keys=749,old=original_table_bytes,new=new_table_bytes,prior_asset_refs=results[1]['prior_assets_referenced'])))
if __name__=='__main__':main()
