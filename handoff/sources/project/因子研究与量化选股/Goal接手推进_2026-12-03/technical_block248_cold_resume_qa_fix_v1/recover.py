"""Read-only cold resume/final QA of already published composite, preserving original native1."""
from pathlib import Path
from collections import Counter
from types import SimpleNamespace
import json,hashlib,sys,importlib.util,os,gzip,heapq
from contextlib import ExitStack
from datetime import datetime
from resume_helper import compile_resume,readonly_function
H=Path(__file__).resolve().parent;G=H.parent;A=G/'technical_block248_composite_assembly_v1';TASK='composite.block248.cold.resume.original4'
def pin(path):
 path=Path(path).resolve();h=hashlib.sha256();n=0
 with path.open('rb')as f:
  for b in iter(lambda:f.read(1<<20),b''):n+=len(b);h.update(b)
 return dict(path=str(path),bytes=n,sha256=h.hexdigest())
def checked(ref):assert pin(ref['path'])==ref,'PIN_DRIFT';return Path(ref['path'])
def doc(path):return json.loads(Path(path).read_bytes())
def load(path,name):
 s=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m

def main():
 assert sys.argv[1:]==['check',TASK];p=doc(H/'PLAN.json')
 for ref in p['pins']+doc(H/'CODE_RELEASE.json')['pins']:checked(ref)
 select=doc(H/'ROOT_COLD_QA_SELECTION.json');assert select['plan']==pin(H/'PLAN.json')and select['code_release']==pin(H/'CODE_RELEASE.json')and select['status']=='ROOT_EXPLICIT_EXISTING_BLOCK_COLD_RESUME_FINAL_QA_ONLY'
 failed=doc(checked(p['original_assembly_exit']));fl=doc(checked(p['original_assembly_launch']));assert failed['source']=='OWN_SUBPROCESS_WAIT'and type(failed['native_exit'])is int and failed['native_exit']==1 and failed['reason']is None and failed['pid']==fl['pid']==49487 and failed['identity']==fl['identity'],'ASSEMBLY_NATIVE1_PRESERVED'
 assert fl['argv']==[str(G.parent.parent/'.venv-qlib/bin/python'),'-B','-u',str(A/'recover.py'),'assemble','composite.block248.109467']and fl['rss_cap']==1<<30 and failed['peak_sampled_rss']<=1<<30,'EXACT_FAILED_ASSEMBLY_ARGV_CAP'
 qa=load(G/'technical_27_2024_firstblock_qa_v1/qa.py','_cold_fix_original_qa');entry,compact,base,core,c,catalog,checker,dependency_proof=qa.metadata_dependencies();sys.path.insert(0,str(G/'technical_daily_compact_assembly_candidate_v4'));from bounded_reader import Reader;from wire_book import WireBook
 oldplan=doc(checked(p['original_plan']));target=doc(checked(oldplan['targets']));blk=target['targets']['109467'][248:252];binding=doc(checked(oldplan['original_scope']));coordinate=p['local_window'];assert all(coordinate[k]==oldplan['window'][k]for k in ['bytes','sha256'])
 expected_binding=dict(schedule=doc(G/'technical_ns2_production_candidate_v3/scopes/bucket_27/2024/ns1/requests/109467.json')['target_sha256'],input=doc(G/'technical_ns2_production_candidate_v3/scopes/bucket_27/2024/ns1/requests/109467.json')['input_manifest_sha256'],mode='prepared_real',format='NATIVE_SHARED_COMPACT_V1',chunk_days=4,scope=[109467]);assert binding==expected_binding
 pairs={(r['source_id'],component)for r in catalog['sources']for component in r['components']};grid={(day,'SHARADAR:109467',sid,component)for day in blk for sid,component in pairs};assert len(grid)==1264 and blk==p['metadata']['dates']
 metadata=dict(binding=binding,native=109467,dates=blk,window=coordinate);assert metadata==p['metadata'],'INDEPENDENT_FULL_METADATA_BINDING'
 cm=doc(checked(p['commit']));source_manifest=doc(checked(cm['composite_source_manifest']));assert cm['composite_source_manifest']==p['source_manifest']and cm['original_annual_producer0']is False and cm['original_single_native_computed_all1264']is False
 reader=Reader(compact);window=c.Window(c.table_from_pin(coordinate,'window',16<<20));namespace=dict(json=json,Counter=Counter,need=compact.need,metadata=metadata,dest=Path(p['commit']['path']).parent,codec=c,book=WireBook(c),win=window,read_committed=reader,grid=grid,core=core)
 function,proof=compile_resume(checked(p['annual_source']),namespace);result=function();assert result['resumed']==1 and result['total']==1264 and result['keys']==grid and result['states']==result['ncounts']==cm['states']and result['commit']==cm and result['owned_blocks']==[p['commit']]
 # Reuse frozen composite input iterator and original sample visitor only; never old main/publish/encode.
 iterate,iterator_proof=readonly_function(A/'recover.py','iter_day',dict(ExitStack=ExitStack,gzip=gzip,json=json,heapq=heapq,datetime=datetime,checked=checked));sources=source_manifest['sources'];apps={a['observation_session']:a for a in target['appointments']};gold=doc(checked(oldplan['gold']));samples={tuple(r['key']):r for r in gold['expected_rows']+gold['stc_expected_rows']if tuple(r['key'])in {tuple(k)for k in oldplan['sample_keys']}};assert len(samples)==4
 deps={tuple(r['key']):r['ordered_close_role_dependencies']for r in doc(checked(gold['ordered_dependencies']))if tuple(r['key'])in samples};found=set();visitor,visitor_ast=qa.original_visit(entry,samples,deps,gold,checker,found)
 def expected_lines():
  for day in blk:
   for row in iterate(c,day,sources[day],{k for k in grid if k[0]==day},core,catalog,apps):yield c.fiscal.line(row)
 wanted=expected_lines();seen=set();rawtypes=Counter();states=Counter()
 def visit(row):
  assert c.fiscal.line(row)==next(wanted);key=tuple(row[k]for k in c.KEY);assert key in grid and key not in seen;seen.add(key);core.validate_rows([row],catalog,{});visitor(row);rawtypes[str(c.raw_payload(row)[0])]+=1;states[row['status']]+=1
 verification=Reader(compact);verification(c,cm,Path(p['commit']['path']).parent,WireBook(c),window,absorb=True,visit=visit);assert next(wanted,None)is None and seen==grid and found==set(samples)and dict(states)==cm['states']
 assert all(e['full_expanded_arrow_bytes']<=128<<20 and e['declared_compact_plus_window']<=128<<20 for e in reader.events+verification.events)
 for ref in p['pins']:checked(ref)
 output=dict(status='EXISTING_COMPOSITE1264_COLD_RESUME_AND_ORIGINAL4_FINAL_QA_PASS_ORIGINAL_ASSEMBLY_NATIVE1_PRESERVED',native_pid=os.getpid(),commit=p['commit'],source_manifest=p['source_manifest'],original_assembly_exit=p['original_assembly_exit'],original_assembly_native_exit=1,original_publish_happened=True,keys=1264,states=dict(states),raw_types=dict(rawtypes),original_samples=4,differences=0,source_wire_equal_all1264=True,resume_counters=dict(resumed=1,total=result['total'],ncounts=result['ncounts'],owned_blocks=result['owned_blocks']),namespace_proof=proof,source_iterator_namespace_proof=iterator_proof,reader_admissions=reader.events+verification.events,original_visitor_ast=visitor_ast,original_annual_producer0=False,single_native_computed1264=False,year_complete=False,annual_independent_validation_started=False,factor_computations=0,reencoded_tables=0,formal_credit=0)
 with(H/'QA_RESULT.json').open('x')as f:json.dump(output,f,indent=2)
 print(json.dumps(output))
if __name__=='__main__':main()
