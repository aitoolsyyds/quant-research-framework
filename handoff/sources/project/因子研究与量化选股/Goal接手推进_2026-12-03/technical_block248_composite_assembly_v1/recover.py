"""Deferred lossless composite block248 from accepted sources; never factor production."""
from pathlib import Path
from collections import Counter
from contextlib import ExitStack
from datetime import datetime
from uuid import uuid4
import json,gzip,heapq,hashlib,sys,os,shutil,ast
from bridge import IteratorDays,branches,execute,load
H=Path(__file__).resolve().parent;G=H.parent;R=G/'technical_recursive_block248_three_dates_v1';TASK='composite.block248.109467';OLD=G/'technical_ns2_production_candidate_v3/scopes/bucket_27/2024/ns1'
def pin(path):
 path=Path(path).resolve();h=hashlib.sha256();n=0
 with path.open('rb')as f:
  for b in iter(lambda:f.read(1<<20),b''):n+=len(b);h.update(b)
 return dict(path=str(path),bytes=n,sha256=h.hexdigest())
def checked(ref):assert pin(ref['path'])==ref,'PIN_DRIFT';return Path(ref['path'])
def doc(p):return json.loads(Path(p).read_bytes())
def save(p,obj):
 with p.open('x')as f:json.dump(obj,f,indent=2)
 return pin(p)
def budget(plan):
 files={str(p.resolve()):p.stat().st_size for root in [H,R]for p in root.rglob('*')if p.is_file()}
 for ref in plan['contributing_payloads']:files[ref['path']]=Path(ref['path']).stat().st_size
 assert sum(files.values())<=256<<20 and shutil.disk_usage(H).free>=8<<30,'SAME_COMPOSITE_256MIB_SHARED_BUDGET';return sum(files.values())

def input_sources(plan):
 adoption=doc(H/'ROOT_COMPOSITE_SELECTION.json');assert adoption['status']=='ROOT_ADOPTED_RECURSIVE321_AND_EXPLICIT_COMPOSITE_BLOCK248_STORAGE'and adoption['plan']==pin(H/'PLAN.json')and adoption['code_release']==pin(H/'CODE_RELEASE.json')
 assert adoption['recursive321_acceptance_evidence'],'ACTUAL_ROOT321_ADOPTION_EVIDENCE_REQUIRED'
 for ref in adoption['recursive321_acceptance_evidence']:checked(ref)
 hand=G/'technical_recursive_block248_phase_handoff_v1';term=doc(hand/'TERMINAL.json');assert term['status']=='THREE_DATE_RECURSIVE321_NATIVE_AND_COLD_STORAGE0_WAIT_ROOT_NOT_FULL4DAY';checked(term['compute']);checked(term['storage']['result'])
 numerical=doc(R/'NUMERICAL_RESULT.json');stored=doc(R/'STORAGE_RESULT.json');handoff_compute=doc(checked(term['compute']));assert term['storage']['result']==pin(R/'STORAGE_RESULT.json')and handoff_compute['numerical_result']==pin(R/'NUMERICAL_RESULT.json');assert numerical['keys']==stored['keys']==321 and stored['full_block_aggregate_checked']is False
 sys.path.insert(0,str(G.parent/'本地自动流水线_2026-12-03/scheduler_v2'));from processes import process_identity
 receipts=[]
 for kind,result in [('compute',numerical),('storage',stored)]:
  phase=R/'native/recursive77.109467.block248.three_dates';l=doc(phase/(kind+'.launch.json'));e=doc(phase/(kind+'.exit.json'));assert e['source']=='OWN_SUBPROCESS_WAIT'and e['native_exit']==0 and e['reason']is None and e['pid']==l['pid']==result['pid']and e['identity']==l['identity']and l['argv']==[str(G.parent.parent/'.venv-qlib/bin/python'),'-B','-u',str(R/'recover.py'),kind,'recursive77.109467.block248.three_dates']and l['rss_cap']==1<<30 and e['peak_sampled_rss']<=1<<30 and process_identity(l['pid'])is None;receipts.append(dict(launch=pin(phase/(kind+'.launch.json')),exit=pin(phase/(kind+'.exit.json'))))
 sources={d:list(refs)for d,refs in plan['accepted_day_inputs'].items()}
 for item in numerical['days']:
  day=doc(checked(item['receipt']));manifest=doc(checked(day['manifest']));assert len(manifest['entries'])==77 and manifest['keys']==107
  for entry in manifest['entries']:
   source=doc(checked(entry['ready']));checked(source['spool']);sources[day['day']].append(dict(ref=source['spool'],gzip=True,kind='recursive',source_ready=entry['ready']))
 assert set(sources)==set(plan['dates'])and all(len(sources[d])==plan['expected_input_files'][d]for d in sources)
 for refs in sources.values():
  for source in refs:checked(source['ref'])
 return sources,receipts,adoption

def iter_day(c,day,sources,expected,core,catalog,apps):
 with ExitStack()as stack:
  streams=[]
  for source in sources:
   path=checked(source['ref']);stream=stack.enter_context(gzip.open(path,'rb')if source['gzip']else path.open('rb'))
   def rows(f=stream):
    previous=None
    for line in f:
     row=json.loads(line);key=tuple(row[k]for k in c.KEY);assert c.fiscal.line(row)==line and key in expected and(previous is None or previous<key);previous=key;yield row
   streams.append(rows())
  seen=set()
  for row in heapq.merge(*streams,key=lambda r:tuple(r[k]for k in c.KEY)):
   key=tuple(row[k]for k in c.KEY);assert key not in seen;seen.add(key);core.validate_rows([row],catalog,{});assert row['origin']=='REAL'and row['native_security_id']==109467;app=apps[day];assert row['signal_available_at']==app['score_at']and row['qualification_asof_at']==app['qualification_asof_at'];assert row['latest_input_available_at']is None or datetime.fromisoformat(row['latest_input_available_at'])<=datetime.fromisoformat(row['signal_available_at']);c.raw_payload(row);yield row
  assert seen==expected and len(seen)==316,'FULL_DISJOINT_COMPONENT_DAY_UNION'

def main():
 assert sys.argv[1:]==['assemble',TASK];plan=doc(H/'PLAN.json')
 for ref in plan['source_pins']+doc(H/'CODE_RELEASE.json')['pins']:checked(ref)
 sources,receipts,adoption=input_sources(plan);assert not(H/'isolated').exists(),'NO_OVERWRITE_OR_RETRY';budget(plan)
 qa=load(G/'technical_27_2024_firstblock_qa_v1/qa.py','_composite_original_QA_helpers');entry,compact,base,core,c,catalog,checker,dependency_proof=qa.metadata_dependencies();sys.path.insert(0,str(G/'technical_daily_compact_assembly_candidate_v4'));from bounded_reader import Reader;from wire_book import WireBook
 coordinate=plan['window'];window=c.Window(c.table_from_pin(coordinate,'window',16<<20));book=WireBook(c);reader=Reader(compact);root=H/'isolated';root.mkdir();folder=root/'109467';folder.mkdir();dest=folder/'block_248'
 # Exact local coordinate copy gives the original annual metadata.window path on future resume.
 local_window=folder/'coordinate_window.parquet'
 with checked(plan['window']).open('rb')as src,local_window.open('xb')as dst:shutil.copyfileobj(src,dst,1<<20)
 coordinate=pin(local_window);assert all(coordinate[k]==plan['window'][k]for k in ['bytes','sha256'])
 binding=doc(checked(plan['original_scope']));save(root/'SCOPE.json',binding);days=doc(checked(plan['targets']))['targets']['109467'];blk=days[248:252];assert blk==plan['dates'];pairs={(s['source_id'],component)for s in catalog['sources']for component in s['components']};grid={(day,'SHARADAR:109467',sid,component)for day in blk for sid,component in pairs};assert len(grid)==1264
 apps={a['observation_session']:a for a in doc(checked(plan['targets']))['appointments']};daily=IteratorDays(c,book,window,folder/('.daily_compact_'+uuid4().hex));perday=[]
 for day in reversed(blk):perday.append(daily.add_records(day,iter_day(c,day,sources[day],{k for k in grid if k[0]==day},core,catalog,apps)))
 packed,digest,actual=daily.finish();assert actual==grid;states=dict(Counter(packed['facts']['status'].to_pylist()));source_manifest=save(H/'COMPOSITE_SOURCE_MANIFEST.json',dict(status='FOUR_DAY1264_ACCEPTED_COMPOSITE_SOURCE_BINDING_NOT_ORIGINAL_ANNUAL_PRODUCER0',sources=sources,recursive_native_receipts=receipts,root_selection=pin(H/'ROOT_COMPOSITE_SELECTION.json'),perday=perday,original_failed_source_exit=plan['original_failure'],factor_computations=0))
 commit=dict(binding=binding,native=109467,dates=blk,window=coordinate,keys=1264,canonical=digest,states=states,composite_source_manifest=source_manifest,original_annual_producer0=False,original_single_native_computed_all1264=False)
 annual=G.parent/'本地自动流水线_2026-12-03/technical_adapter/price265_full_native_adapter_v1/annual.py';tail,resume,guard,tailproof,tree=branches(annual)
 namespace=dict(codec=c,core=core,compact=packed,book=book,win=window,read_committed=reader,Path=Path,Counter=Counter,os=os,shutil=shutil,uuid4=uuid4,need=compact.need,req=dict(rss_cap=1<<30,output_cap=256<<20,disk_reserve=8<<30),folder=folder,out=root,dest=dest,native=109467,off=248,grid=grid,commit=commit,metadata=dict(binding=binding,native=109467,dates=blk,window=coordinate),resumed=0,published=0,peak=0,event=lambda value:None)
 for name in ['dir_size']:
  node=next(n for n in tree.body if isinstance(n,ast.FunctionDef)and n.name==name);exec(compile(ast.Module(body=[node],type_ignores=[]),str(annual),'exec'),namespace)
 # The original guard has nonlocal peak, so expose the same body with only nonlocal removed.
 guard.body=[n for n in guard.body if not isinstance(n,ast.Nonlocal)];guard.body.insert(0,ast.Global(names=['peak']));ast.fix_missing_locations(guard);exec(compile(ast.Module(body=[guard],type_ignores=[]),str(annual)+':private_guard_scope_only','exec'),namespace)
 original_guard=namespace['guard']
 def total_guard():original_guard();budget(plan)
 namespace['guard']=total_guard
 k,hit,committed=execute(tail,namespace,'original_generated_publish_tail');assert k==grid and hit==states;cleanup=daily.cleanup_published(dest,committed,k,hit);del packed;namespace.pop('compact',None);budget(plan)
 # Cold original resume branch, exact bytes unchanged; no call to original annual/runtime.
 before={str(p):pin(p)for p in dest.iterdir()if p.is_file()};cold=Reader(compact);namespace.update(book=WireBook(c),read_committed=cold);rk,rh,rc=execute(resume,namespace,'original_generated_resume_branch');assert rk==grid and rh==states and all(pin(Path(path))==ref for path,ref in before.items())
 gold=doc(checked(plan['gold']));samples={tuple(r['key']):r for r in gold['expected_rows']+gold['stc_expected_rows']if tuple(r['key'])in {tuple(k)for k in plan['sample_keys']}};deps={tuple(r['key']):r['ordered_close_role_dependencies']for r in doc(checked(gold['ordered_dependencies']))if tuple(r['key'])in samples};found=set();visit_sample,visitor_ast=qa.original_visit(entry,samples,deps,gold,checker,found)
 def expected_lines():
  for day in blk:
   for row in iter_day(c,day,sources[day],{k for k in grid if k[0]==day},core,catalog,apps):yield c.fiscal.line(row)
 source_iterator=expected_lines();seen=set()
 def visit(row):
  assert c.fiscal.line(row)==next(source_iterator);key=tuple(row[k]for k in c.KEY);assert key not in seen;seen.add(key);core.validate_rows([row],catalog,{});visit_sample(row)
 verification=Reader(compact);verification(c,committed,dest,WireBook(c),window,absorb=True,visit=visit);assert next(source_iterator,None)is None and seen==grid and found==set(samples)and len(found)==4
 assert all(e['full_expanded_arrow_bytes']<=128<<20 and e['declared_compact_plus_window']<=128<<20 for e in reader.events+cold.events+verification.events);assert not(folder/'READY.json').exists()and not(root/'READY.json').exists();budget(plan)
 result=dict(status='COMPOSITE_ORIGINAL_BLOCK248_1264_LOSSLESS_STORAGE_COLD_RESUME_AND_ORIGINAL4_PASS_NOT_ANNUAL_PRODUCER0_OR_YEAR',pid=os.getpid(),keys=1264,dates=blk,commit=pin(dest/'COMMIT.json'),source_manifest=source_manifest,states=states,canonical=digest,original_samples=4,differences=0,reader_admissions=reader.events+cold.events+verification.events,source_wire_equality_all1264=True,cold_resume_unchanged=True,tail_proof=tailproof,cleanup=cleanup,original_visitor_ast=visitor_ast,original_annual_producer0=False,single_native_computed1264=False,year_complete=False,annual_independent_validation_started=False,formal_credit=0,factor_computations=0,shared_output_bytes=budget(plan));save(H/'COMPOSITE_RESULT.json',result);budget(plan);print(json.dumps(result))
if __name__=='__main__':main()
