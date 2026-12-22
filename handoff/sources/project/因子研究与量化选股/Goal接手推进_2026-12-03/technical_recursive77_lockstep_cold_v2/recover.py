"""Two original Readers lockstep per source group, no duplicated whole-block spool."""
from pathlib import Path
from collections import Counter
import importlib.util,json,sys,os,hashlib
H=Path(__file__).resolve().parent;G=H.parent;V=G/'technical_recursive77_metadata_container_v1';sys.path.insert(0,str(V));import container as C

def load(path,name):
 s=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m

def main():
 assert sys.argv[1:]==['pack','pilot_metadata']
 for ref in json.loads((H/'RELEASE.json').read_text())['pins']:C.checked(ref)
 plan=json.loads((V/'PLAN.json').read_text());physical=C.pin(V/'metadata.tar.gz');metadata=C.Metadata(physical,plan);source=json.loads(C.checked(plan['documents']['STORAGE_RESULT.json']['original_json']).read_text());restored=metadata.doc('STORAGE_RESULT.json');assert source==restored
 for name,item in plan['documents'].items():assert metadata.raw(name)==C.checked(item['original_json']).read_bytes()
 qa=load(G/'technical_27_2024_firstblock_qa_v1/qa.py','_lockstep_original_qa');entry,compact,base,core,c,catalog,checker,proof=qa.metadata_dependencies();sys.path.insert(0,str(G/'technical_daily_compact_assembly_candidate_v4'));sys.path.insert(0,str(G.parent/'本地自动流水线_2026-12-03/tech265_capacity_checkpoint_wire_v2'));from bounded_reader import Reader;from wire_book import WireBook
 window=c.Window(c.table_from_pin(plan['source_window'],'window',16<<20));left,right=Reader(compact),Reader(compact);leftbook,rightbook=WireBook(c),WireBook(c);keys=set();states=Counter();rawbits=hashlib.sha256();max_group_bytes=0;tables={};members=[]
 for a,b in zip(source['groups'],restored['groups'],strict=True):
  assert a==b;ref=a['commit'];name=str(Path(ref['path']).relative_to(plan['source_root']));original=json.loads(C.checked(ref).read_text());cm=metadata.doc(name);assert cm==original and metadata.source(name)['original_json']==ref;members.append(metadata.source(name));expected=[]
  def first(row):expected.append(c.fiscal.line(row))
  left(c,original,Path(ref['path']).parent,leftbook,window,absorb=True,visit=first);max_group_bytes=max(max_group_bytes,sum(map(len,expected)));assert sum(map(len,expected))<=32<<20,'BOUNDED_ONE_SOURCE_CANONICAL_BYTES';cursor=[0]
  def second(row):
   i=cursor[0];assert i<len(expected)and c.fiscal.line(row)==expected[i],'ORIGINAL_READER_ROW_BYTES';cursor[0]+=1;key=tuple(row[k]for k in c.KEY);assert key not in keys;keys.add(key);core.validate_rows([row],catalog,{});assert row['origin']=='REAL'and row['native_security_id']==109467 and row['source_namespace_id']==1;rawbits.update(c.wire([list(key),row['status'],c.raw_payload(row)]));states[row['status']]+=1
  right(c,cm,Path(ref['path']).parent,rightbook,window,absorb=True,visit=second);assert cursor[0]==len(expected);tables.update({x['path']:x for x in cm['tables'].values()});del expected
 p=json.loads(C.checked(json.loads((Path(plan['source_root'])/'PLAN_REF.json').read_text())).read_text());expected_grid={(day,'SHARADAR:109467',s['source_id'],component)for day in p['days']for s in catalog['sources']if s['source_id']in p['sources']for component in s['components']};assert keys==expected_grid and len(keys)==428 and dict(states)==source['states']
 for ref in tables.values():C.checked(ref)
 bad=json.loads(C.checked(source['groups'][0]['commit']).read_text());bad['canonical']='0'*64
 try:Reader(compact)(c,bad,Path(source['groups'][0]['commit']['path']).parent,WireBook(c),window,absorb=True)
 except ValueError as e:assert 'COMPACT_FULL_WIRE_OR_COUNT_DRIFT'in str(e)
 else:raise AssertionError('WRONG_CANONICAL_MUST_BE_REJECTED')
 result=dict(status='LOCKSTEP_ORIGINAL_READER428_BYTE_RAWBITS_AND_METADATA_CONTAINER_PASS_NOT_YEAR_LAYOUT_SOLUTION',pid=os.getpid(),keys=428,groups=308,metadata_docs=309,metadata_raw_bytes=sum(x['original_json']['bytes']for x in plan['documents'].values()),container=physical,manifest= C.pin(V/'PLAN.json'),metadata_archive_plus_manifest_bytes=physical['bytes']+(V/'PLAN.json').stat().st_size,parquet_unchanged=len(tables),row_byte_comparisons=428,rawbits_sha256=rawbits.hexdigest(),states=dict(states),max_group_canonical_in_memory_bytes=max_group_bytes,new_big_spool_written=False,old_engineering_QA_witness=json.loads((H/'ENGINEERING_QA_ARTIFACT.json').read_text())['artifact'],original_native_reader_wrong_canonical_rejected=True,member_source_type=members[0]['kind'],old_metadata_and_raw_deleted=False,formula_calls=0,original_numeric_samples=0,all_key_arithmetic=False,whole_year_capacity_proved=False,footer_obstruction_not_solved=True,formal_credit=0)
 with(H/'RESULT.json').open('x')as f:json.dump(result,f,ensure_ascii=False,indent=2)
 print(json.dumps(dict(keys=428,container=physical['bytes'],manifest=(V/'PLAN.json').stat().st_size,max_group=max_group_bytes)))
if __name__=='__main__':main()
