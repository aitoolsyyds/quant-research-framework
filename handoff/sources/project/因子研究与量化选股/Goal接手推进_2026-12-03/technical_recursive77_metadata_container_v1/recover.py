"""Actual pilot metadata pack + original cold Reader same-row byte comparison, no formulas."""
from pathlib import Path
from collections import Counter
from datetime import datetime
import json,sys,os,gzip,hashlib,importlib.util
import container as C
H=Path(__file__).resolve().parent;G=H.parent

def load(path,name):
 s=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m
def save(name,value):
 with(H/name).open('x')as f:json.dump(value,f,ensure_ascii=False,indent=2)
 return C.pin(H/name)
def main():
 assert sys.argv[1:]==['pack','pilot_metadata'];release=json.loads((H/'RELEASE.json').read_text())
 for ref in release['pins']:C.checked(ref)
 plan=json.loads((H/'PLAN.json').read_text());archive=C.pack(plan,H/'metadata.tar.gz');metadata=C.Metadata(archive,plan)
 for name,item in plan['documents'].items():assert metadata.raw(name)==C.checked(item['original_json']).read_bytes()
 original=json.loads(C.checked(plan['documents']['STORAGE_RESULT.json']['original_json']).read_text());restored=metadata.doc('STORAGE_RESULT.json');assert restored==original
 qa=load(G/'technical_27_2024_firstblock_qa_v1/qa.py','_metadata_container_original_qa');entry,compact,base,core,c,catalog,checker,proof=qa.metadata_dependencies()
 sys.path.insert(0,str(G/'technical_daily_compact_assembly_candidate_v4'));sys.path.insert(0,str(G.parent/'本地自动流水线_2026-12-03/tech265_capacity_checkpoint_wire_v2'));from bounded_reader import Reader;from wire_book import WireBook
 window=c.Window(c.table_from_pin(plan['source_window'],'window',16<<20));root=Path(plan['source_root']);R=root.parents[1];p=json.loads(C.checked(json.loads((root/'PLAN_REF.json').read_text())).read_text());target=json.loads(C.checked(p['targets']).read_text());apps={a['observation_session']:a for a in target['appointments']};expected={(d,'SHARADAR:109467',s['source_id'],comp)for d in p['days']for s in catalog['sources']if s['source_id']in p['sources']for comp in s['components']};assert len(expected)==428
 tablepins={};spool=H/'original_reader_canonical.jsonl.gz';original_book=WireBook(c);first=Reader(compact);seen=set();first_raw=hashlib.sha256();states=Counter()
 with gzip.open(spool,'xb')as raw:
  def visit(row):
   key=tuple(row[k]for k in c.KEY);assert key in expected and key not in seen;seen.add(key);core.validate_rows([row],catalog,{});raw.write(c.fiscal.line(row));first_raw.update(c.wire([list(key),row['status'],c.raw_payload(row)]));states[row['status']]+=1
  for group in original['groups']:
   cm=json.loads(C.checked(group['commit']).read_text());tablepins.update({r['path']:r for r in cm['tables'].values()});first(c,cm,Path(group['commit']['path']).parent,original_book,window,absorb=True,visit=visit)
 assert seen==expected and dict(states)==original['states'];del original_book,first
 second=Reader(compact);cold=WireBook(c);seen2=set();raw2=hashlib.sha256();sources=[]
 with gzip.open(spool,'rb')as raw:
  def compare(row):
   line=c.fiscal.line(row);assert line==next(raw),'ORIGINAL_READER_RESTORED_METADATA_ROW_BYTES';key=tuple(row[k]for k in c.KEY);assert key in expected and key not in seen2;seen2.add(key);core.validate_rows([row],catalog,{});assert row['native_security_id']==109467 and row['source_namespace_id']==1 and row['origin']=='REAL';app=apps[key[0]];assert row['signal_available_at']==app['score_at']and row['qualification_asof_at']==app['qualification_asof_at'];assert row['latest_input_available_at']is None or datetime.fromisoformat(row['latest_input_available_at'])<=datetime.fromisoformat(row['signal_available_at']);raw2.update(c.wire([list(key),row['status'],c.raw_payload(row)]))
  for group in restored['groups']:
   name=str(Path(group['commit']['path']).relative_to(root));source=metadata.source(name);assert source['original_json']==group['commit'];cm=metadata.doc(name);sources.append(source);second(c,cm,Path(group['commit']['path']).parent,cold,window,absorb=True,visit=compare)
  assert raw.read()==b''
 assert seen2==expected and raw2.hexdigest()==first_raw.hexdigest()
 for ref in tablepins.values():C.checked(ref)
 total=sum(r['original_json']['bytes']for r in plan['documents'].values());save('RESULT.json',dict(status='ACTUAL309_METADATA_DOCS_LOSSLESS_AND_ORIGINAL_READER428_ROW_BYTES_RAWBITS_FULLGRID_PASSED_NOT_YEAR_CAPACITY',pid=os.getpid(),keys=428,groups=308,metadata_documents=309,original_metadata_bytes=total,container=archive,container_bytes=archive['bytes'],metadata_bytes_saved=total-archive['bytes'],all_original_metadata_bytes_exact=True,parquet_files_unchanged=len(tablepins),row_byte_comparisons=428,rawbits_sha256=raw2.hexdigest(),states=dict(states),original_reader_source=plan['reader_source'],cold_original_semantics=True,source_type=sources[0]['kind'],no_fake_original_file_pin=True,old_sources_deleted=False,formula_calls=0,original_numeric_samples=0,all_key_arithmetic=False,whole_year_capacity_proved=False,reader_events=second.events,canonical_spool=C.pin(spool),formal_credit=0))
 print(json.dumps(dict(keys=428,old_metadata=total,new_container=archive['bytes'],saved=total-archive['bytes'],result=C.pin(H/'RESULT.json'))))
if __name__=='__main__':main()
