"""Original codec/Reader capacity measurement, shared finite+recursive whole-block limit."""
from pathlib import Path
import sys,json
import api as A

def combine(w,items):
 assert items and all(i['window']==w for i in items),'ONE_IDENTICAL_WINDOW'
 r=dict(encoded_bytes=w['bytes']+sum(i['encoded_bytes']for i in items),logical_bytes=w['arrow_bytes']+sum(i['logical_bytes']-w['arrow_bytes']for i in items),declared_bytes=w['arrow_bytes']+sum(i['declared_bytes']-w['arrow_bytes']for i in items),window_once=True,limit=128<<20)
 assert max(r[k]for k in ['encoded_bytes','logical_bytes','declared_bytes'])<=128<<20,'FULL_BLOCK_FINITE_RECURSIVE128_WINDOW_ONCE';return r

def audit(p,result,scope):
 fresult=A.doc(A.checked(p['finite_storage']));f=fresult['logical_admission'];w=dict(sha256=p['window']['sha256'],bytes=p['window']['bytes'],arrow_bytes=f['window_bytes']);r=result['recursive_union_budget']
 items=[dict(window=w,encoded_bytes=sum(x['bytes']for x in fresult['tables'].values()),logical_bytes=f['full_expanded_arrow_bytes'],declared_bytes=f['declared_compact_plus_window']),dict(window=w,**{k:r[k]for k in ['encoded_bytes','logical_bytes','declared_bytes']})]
 assert fresult['days']==p['finite_days'] and fresult['keys']==209*len(p['finite_days']);extra=0;inherited_sources=[]
 if p['offset']==0:
  qa=A.load(A.G/'technical_27_2024_firstblock_qa_v1/qa.py','_inherited_capacity_metadata');entry,compact,base,core,c,catalog,checker,_=qa.metadata_dependencies();sys.path.insert(0,str(A.G/'technical_daily_compact_assembly_candidate_v4'));from bounded_reader import Reader;from wire_book import WireBook
  window=c.Window(c.table_from_pin(p['window'],'window',16<<20));assert window.arrow_bytes==w['arrow_bytes']
  cm=A.doc(A.checked(p['jan2_finite_commit']));assert cm['window']['sha256']==w['sha256']and cm['keys']==209
  reader=Reader(compact);reader(c,cm,Path(p['jan2_finite_commit']['path']).parent,WireBook(c),window,absorb=True);e=reader.events[-1];items.append(dict(window=w,encoded_bytes=sum(x['bytes']for x in cm['tables'].values()),logical_bytes=e['full_expanded_arrow_bytes'],declared_bytes=e['declared_compact_plus_window']));extra+=209
  old=A.doc(A.checked(p['jan2_recursive_result']));x=old['whole128MiB'];assert old['keys']==107 and old['original_samples']==3
  first=A.doc(A.checked(old['groups'][0]['commit']));assert first['window']['sha256']==w['sha256']
  items.append(dict(window=w,**{k:x[k]for k in ['encoded_bytes','logical_bytes','declared_bytes']}));extra+=107
  rows=[]
  with A.checked(p['jan3_finite_wire']).open('rb')as stream:
   for line in stream:
    row=json.loads(line);assert c.fiscal.line(row)==line and row['period_id']=='2024-01-03';core.validate_rows([row],catalog,{});rows.append(row)
  assert len(rows)==209 and len({tuple(row[k]for k in c.KEY)for row in rows})==209
  tables,digest=c.encode(rows,window);book=WireBook(c);packed=book.pack(tables);folder=Path(scope)/'inherited_capacity_jan3';folder.mkdir();refs={name:c.write_parquet(folder/(name+'.parquet'),t)for name,t in packed.items()};commit=dict(keys=209,canonical=digest,states=dict(__import__('collections').Counter(r['status']for r in rows)),tables=refs,window=p['window']);rd=Reader(compact);rd(c,commit,folder,book,window,absorb=True);ev=rd.events[-1];inherited_sources.append(dict(kind='JAN3_EXISTING_FINITE_CAPACITY_REENCODE_NOT_FACTOR',commit=A.save(folder/'COMMIT.json',commit),source=p['jan3_finite_wire']));items.append(dict(window=w,encoded_bytes=sum(x['bytes']for x in refs.values()),logical_bytes=ev['full_expanded_arrow_bytes'],declared_bytes=ev['declared_compact_plus_window']));extra+=209
 aggregate=combine(w,items);assert result['keys']+fresult['keys']+extra==316*len(p['original_dates']),'FULL_BLOCK316_AXIS_WITH_ADOPTED_INPUTS'
 return dict(inherited_capacity_sources=inherited_sources,aggregate128=aggregate,finite_storage=p['finite_storage'],new_recursive_keys=result['keys'],adopted_extra_keys=extra,full_block_keys=316*len(p['original_dates']),adopted_results_not_recomputed=True,annual_output_bytes=A.annual_guard(p))
