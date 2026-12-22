"""Separated original-source canonical hashes then fresh target cold Reader; no factor math."""
from pathlib import Path
from collections import Counter
import sys,json,os,hashlib,importlib.util
H=Path(__file__).resolve().parent;G=H.parent;V=G/'technical_recursive77_metadata_container_v1';sys.path.insert(0,str(V));import container as C

def load(path,name):
 s=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m

def main():
 kind,task=sys.argv[1:];assert kind in['source','restore']and task=='two_fragment_cold'
 for ref in json.loads((H/'RELEASE.json').read_text())['pins']:C.checked(ref)
 plan=json.loads((H/'PLAN.json').read_text());qa=load(G/'technical_27_2024_firstblock_qa_v1/qa.py','_fresh_cold_original_qa');entry,compact,base,core,c,catalog,checker,proof=qa.metadata_dependencies();sys.path.insert(0,str(G/'technical_daily_compact_assembly_candidate_v4'));sys.path.insert(0,str(G.parent/'本地自动流水线_2026-12-03/tech265_capacity_checkpoint_wire_v2'));from bounded_reader import Reader;from wire_book import WireBook
 window=c.Window(c.table_from_pin(plan['window'],'window',16<<20))
 if kind=='source':
  rows={};states=Counter()
  def visit(row):
   key=tuple(row[k]for k in c.KEY);assert key not in rows;core.validate_rows([row],catalog,{});rows[key]=hashlib.sha256(c.fiscal.line(row)).hexdigest();states[row['status']]+=1
  for block in plan['blocks']:
   stored=json.loads(C.checked(block['storage']).read_text());book=WireBook(c);reader=Reader(compact)
   for group in stored['groups']:
    cm=json.loads(C.checked(group['commit']).read_text());reader(c,cm,Path(group['commit']['path']).parent,book,window,absorb=True,visit=visit)
  assert len(rows)==749
  result=dict(status='ORIGINAL_ACCEPTED_COLD_ROWS_CANONICAL_HASH_SOURCE_NOT_NUMERIC_EXPECTATION',pid=os.getpid(),rows=[dict(key=list(k),sha256=v)for k,v in sorted(rows.items())],states=dict(states),keys=749,formula_calls=0)
  with(H/'SOURCE_CANONICAL_HASHES.json').open('x')as f:json.dump(result,f,ensure_ascii=False,indent=2)
 else:
  l=json.loads((H/'native/two_fragment_cold/source.launch.json').read_text());e=json.loads((H/'native/two_fragment_cold/source.exit.json').read_text());assert e['native_exit']==0 and e['source']=='OWN_SUBPROCESS_WAIT'and e['pid']==l['pid']and e['identity']==l['identity'];source=json.loads((H/'SOURCE_CANONICAL_HASHES.json').read_text());assert source['pid']==e['pid'];expected={tuple(x['key']):x['sha256']for x in source['rows']};book=WireBook(c);reader=Reader(compact);seen=set();rawbits=hashlib.sha256();states=Counter()
  def visit(row):
   key=tuple(row[k]for k in c.KEY);assert key not in seen and hashlib.sha256(c.fiscal.line(row)).hexdigest()==expected[key];seen.add(key);core.validate_rows([row],catalog,{});assert row['origin']=='REAL'and row['native_security_id']==109467 and row['source_namespace_id']==1;states[row['status']]+=1;rawbits.update(c.wire([list(key),row['status'],c.raw_payload(row)]))
  for block in plan['blocks']:
   cm=json.loads(C.checked(block['commit']).read_text());assert cm['window']==plan['window'];reader(c,cm,Path(block['commit']['path']).parent,book,window,absorb=True,visit=visit)
  assert seen==set(expected)and len(seen)==749 and dict(states)==source['states']
  result=dict(status='FRESH_PROCESS_ORIGINAL_READER749_FULL_CANONICAL_HASH_GRID_STATES_RAWBITS_COLD_PASS_NOT_FACTOR_ARITHMETIC',pid=os.getpid(),keys=749,states=dict(states),canonical_source=C.pin(H/'SOURCE_CANONICAL_HASHES.json'),rawbits_sha256=rawbits.hexdigest(),reader_events=reader.events,phase='restore_only_new_process',source_phase_ended_before_restore=True,formula_calls=0,formal_credit=0,year_fit_proved=False)
  with(H/'RESULT.json').open('x')as f:json.dump(result,f,ensure_ascii=False,indent=2)
 print(json.dumps(dict(phase=kind,pid=os.getpid(),keys=749)))
if __name__=='__main__':main()
