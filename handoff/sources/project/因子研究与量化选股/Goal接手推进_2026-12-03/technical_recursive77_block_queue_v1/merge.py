"""Original dictionary-index rebase over already cold-checked daily tables; no factor recompute."""
from pathlib import Path
from types import SimpleNamespace,FunctionType
from collections import Counter
import sys,json,os
import api
G=api.G

def merge(scope,p):
 chain=api.doc(scope/'CHAIN_INPUT.json')['commits'];qa=api.load(G/'technical_27_2024_firstblock_qa_v1/qa.py','_block_merge_original_qa');entry,compact,base,core,c,catalog,checker,_=qa.metadata_dependencies();sys.path.insert(0,str(G/'technical_daily_compact_assembly_candidate_v4'));sys.path.insert(0,str(G.parent/'本地自动流水线_2026-12-03/tech265_capacity_checkpoint_wire_v2'));from bounded_reader import Reader;from wire_book import WireBook;from assembly import CompactDays
 layout=api.load(G/'technical_recursive77_block_layout_v1/recover.py','_accepted_merge_finish');window=c.Window(c.table_from_pin(p['window'],'window',16<<20));book,cold=WireBook(c),WireBook(c)
 for ref in chain:
  cm=api.doc(api.checked(ref));Reader(compact)(c,cm,Path(ref['path']).parent,book,window,absorb=True);Reader(compact)(c,cm,Path(ref['path']).parent,cold,window,absorb=True)
 days=SimpleNamespace(codec=c,book=book,window=window,parts={},keys=set(),canonical=None);parts={}
 for day in p['days']:
  r=api.doc(scope/'days'/day/'STORAGE_RESULT.json');ref=r['commit'];cm=api.doc(api.checked(ref));assert cm['keys']==107 and cm['window']==p['window'];folder=Path(ref['path']).parent;reader=Reader(compact);keys,_=reader(c,cm,folder,book,window,absorb=True);assert not keys&days.keys;days.keys|=keys;tables,_=reader.load(c,cm,folder,book,window,absorb=False);days.parts[day]=tables;parts[day]=(ref,cm)
 def rows(day):
  ref,cm=parts[day];yield from api.iter_rows(Reader(compact),c,cm,Path(ref['path']).parent,book,window)
 packed,digest,keys=layout.finish_function(CompactDays.finish,lambda day:(c.fiscal.line(row)for row in rows(day)))(days);assert len(keys)==p['keys'];out=scope/'stored';out.mkdir();tables={name:c.write_parquet(out/(name+'.parquet'),table)for name,table in packed.items()};states=dict(Counter(packed['facts']['status'].to_pylist()));del packed
 cm=dict(keys=p['keys'],canonical=digest,states=states,tables=tables,window=p['window'],asset_parent_commits=chain,layout='ORIGINAL_7TABLES_RECURSIVE_BLOCK_YEAR_BOOK_CHAIN_V1');commit=api.save(out/'COMMIT.json',cm)
 oracle=api.doc(api.checked(p['oracle']));samples={tuple(x['key']):x for x in oracle['expected_rows']+oracle['stc_expected_rows']if x['key']in p['original_gold_keys']};assert len(samples)==len(p['original_gold_keys']);deps={tuple(x['key']):x['ordered_close_role_dependencies']for x in api.doc(api.checked(oracle['ordered_dependencies']))if tuple(x['key'])in samples};found=set();visitor,_=qa.original_visit(entry,samples,deps,oracle,checker,found);lines=(c.fiscal.line(row)for day in sorted(p['days'])for row in rows(day));seen=set()
 def visit(row):
  assert c.fiscal.line(row)==next(lines);key=tuple(row[k]for k in c.KEY);assert key not in seen;seen.add(key);core.validate_rows([row],catalog,{});visitor(row)
 reader=Reader(compact);reader(c,cm,out,cold,window,absorb=True,visit=visit);assert next(lines,None)is None and seen==keys and found==set(samples);event=reader.events[-1];r=dict(pid=os.getpid(),keys=p['keys'],commit=commit,states=states,original_numeric_samples=len(found),recursive_union_budget=dict(encoded_bytes=sum(x['bytes']for x in tables.values()),logical_bytes=event['full_expanded_arrow_bytes'],declared_bytes=event['declared_compact_plus_window'],window_once=True,limit=128<<20),daily_source_commits=[parts[d][0]for d in p['days']],asset_parent_commits=chain,layout_version='BLOCK_YEAR_BOOK_CHAIN_V1',formula_calls=0,formal_credit=0)
 cap=api.load(api.A.V1/'capacity.py','_block_merge_original_128capacity');ns=vars(cap)|dict(A=api);audit=FunctionType(cap.audit.__code__,ns,cap.audit.__name__);r['full_block_capacity']=audit(p,r,scope);api.annual_guard(p);return r
