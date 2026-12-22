"""Block aggregation using tested CompactDays.finish and original codec/Book/Reader."""
from pathlib import Path
from types import SimpleNamespace
from collections import Counter
from datetime import datetime
import sys,json,gzip,hashlib
import api
H=api.H;G=api.G

def store(scope,p):
 api.selection('storage',p);phase=scope/'native'/p['task'];l=api.doc(phase/'compute.launch.json');e=api.doc(phase/'compute.exit.json');made=api.doc(scope/'NUMERICAL_RESULT.json');assert type(e['native_exit'])is int and e['source']=='OWN_SUBPROCESS_WAIT'and e['native_exit']==0 and e['reason']is None and e['pid']==l['pid']==made['pid']and e['identity']==l['identity'];assert l['argv']==[str(G.parents[1]/'.venv-qlib/bin/python'),'-B','-u',str(scope/'recover.py'),'compute',p['task']]
 sys.path.insert(0,str(G.parent/'本地自动流水线_2026-12-03/scheduler_v2'));from processes import process_identity;assert process_identity(e['pid'])!=tuple(e['identity'])
 chain=api.doc(scope/'CHAIN_INPUT.json')['commits'];api.annual_guard(p);qa=api.load(G/'technical_27_2024_firstblock_qa_v1/qa.py','_block_queue_original_qa');entry,compact,base,core,c,catalog,checker,_=qa.metadata_dependencies();sys.path.insert(0,str(G/'technical_daily_compact_assembly_candidate_v4'));sys.path.insert(0,str(G.parent/'本地自动流水线_2026-12-03/tech265_capacity_checkpoint_wire_v2'));from bounded_reader import Reader;from wire_book import WireBook;from assembly import CompactDays
 layout=api.load(G/'technical_recursive77_block_layout_v1/recover.py','_tested_block_compact_finish');window=c.Window(c.table_from_pin(p['window'],'window',16<<20));book,cold=WireBook(c),WireBook(c)
 for ref in chain:
  cm=api.doc(api.checked(ref));assert cm['window']==p['window'];Reader(compact)(c,cm,Path(ref['path']).parent,book,window,absorb=True);Reader(compact)(c,cm,Path(ref['path']).parent,cold,window,absorb=True)
 sources={};archive_refs={}
 for record in made['days']:
  dayfile=api.checked(record['receipt']);day=api.doc(dayfile);manifestfile=api.checked(day['manifest']);manifest=api.doc(manifestfile);assert day['day']in p['days']and manifest['keys']==107 and len(manifest['entries'])==77;sources[day['day']]=[]
  for item in manifest['entries']:
   ready=api.doc(api.checked(item['ready']));api.checked(ready['spool']);sources[day['day']].append(ready)
   if Path(item['ready']['path']).is_relative_to(scope):archive_refs[str(Path(item['ready']['path']).relative_to(scope))]=item['ready']
  for ref in[record['receipt'],day['manifest']]:archive_refs[str(Path(ref['path']).relative_to(scope))]=ref
 assert set(sources)==set(p['days']);target=api.doc(api.checked(p['targets']));apps={a['observation_session']:a for a in target['appointments']};expected={(d,'SHARADAR:109467',s['source_id'],comp)for d in p['days']for s in catalog['sources']if s['source_id']in p['sources']for comp in s['components']};assert len(expected)==p['keys']
 def rows(day):
  seen=set()
  for ready in sorted(sources[day],key=lambda x:x['source_id']):
   wanted={tuple(k)for k in ready['keys']};hit=set()
   with gzip.open(api.checked(ready['spool']),'rb')as stream:
    for line in stream:
     row=json.loads(line);key=tuple(row[k]for k in c.KEY);assert c.fiscal.line(row)==line and key in wanted and key in expected and key not in seen;seen.add(key);hit.add(key);core.validate_rows([row],catalog,{});app=apps[day];assert row['origin']=='REAL'and row['source_namespace_id']==1 and row['native_security_id']==109467 and row['signal_available_at']==app['score_at']and row['qualification_asof_at']==app['qualification_asof_at'];assert row['latest_input_available_at']is None or datetime.fromisoformat(row['latest_input_available_at'])<=datetime.fromisoformat(row['signal_available_at']);yield row
   assert hit==wanted
  assert len(seen)==107
 days=SimpleNamespace(codec=c,book=book,window=window,parts={},keys=set(),canonical=None)
 for day in p['days']:
  tables,digest=c.encode(rows(day),window);days.parts[day]=book.pack(tables);days.keys.update(k for k in expected if k[0]==day)
 packed,digest,keys=layout.finish_function(CompactDays.finish,lambda day:(c.fiscal.line(row)for row in rows(day)))(days);assert keys==expected;out=scope/'stored';out.mkdir();tables={name:c.write_parquet(out/(name+'.parquet'),table)for name,table in packed.items()};states=dict(Counter(packed['facts']['status'].to_pylist()));del packed
 cm=dict(source_group=dict(day=p['days'][0],source_id='__ALL_RECURSIVE77__'),keys=len(keys),canonical=digest,states=states,tables=tables,window=p['window'],asset_parent_commits=chain,layout='ORIGINAL_7TABLES_RECURSIVE_BLOCK_YEAR_BOOK_CHAIN_V1');commit=api.save(out/'COMMIT.json',cm);oracle=api.doc(api.checked(p['oracle']));samples={tuple(x['key']):x for x in oracle['expected_rows']+oracle['stc_expected_rows']if x['key'][0]in p['days']and x['key'][1]=='SHARADAR:109467'and x['key'][2]in p['sources']};assert sorted(map(list,samples))==p['original_gold_keys'];deps={tuple(x['key']):x['ordered_close_role_dependencies']for x in api.doc(api.checked(oracle['ordered_dependencies']))if tuple(x['key'])in samples};found=set();visit_sample,_=qa.original_visit(entry,samples,deps,oracle,checker,found);wanted_lines=(c.fiscal.line(row)for day in sorted(p['days'])for row in rows(day));seen=set()
 def visit(row):
  assert c.fiscal.line(row)==next(wanted_lines);key=tuple(row[k]for k in c.KEY);assert key not in seen;seen.add(key);visit_sample(row)
 reader=Reader(compact);reader(c,cm,out,cold,window,absorb=True,visit=visit);assert next(wanted_lines,None)is None and seen==expected and found==set(samples);event=reader.events[-1];r=dict(pid=__import__('os').getpid(),keys=p['keys'],commit=commit,states=states,groups=[dict(commit=commit)],original_numeric_samples=len(found),recursive_union_budget=dict(encoded_bytes=sum(x['bytes']for x in tables.values()),logical_bytes=event['full_expanded_arrow_bytes'],declared_bytes=event['declared_compact_plus_window'],window_once=True,limit=128<<20),raw_refs=[ready['spool']for values in sources.values()for ready in values],producer_metadata_refs=archive_refs,asset_parent_commits=chain,source_compute=dict(launch=api.pin(phase/'compute.launch.json'),exit=api.pin(phase/'compute.exit.json')),layout_version='BLOCK_YEAR_BOOK_CHAIN_V1',old_failure_inputs_preserved=True,formal_credit=0)
 assert len(p['days'])==1 and p['keys']==107;api.annual_guard(p);return r
