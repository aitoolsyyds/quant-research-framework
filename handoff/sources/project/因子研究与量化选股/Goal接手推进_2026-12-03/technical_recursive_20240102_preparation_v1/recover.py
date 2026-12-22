"""Prepared full77 Jan2 recursive sink entry. No numerical action on import/prepare."""
from pathlib import Path
from collections import Counter
import importlib.util,json,sys,os,hashlib,shutil
H=Path(__file__).resolve().parent;G=H.parent;NATIVE=109467;DAY='2024-01-02';TASK='recursive77.109467.20240102'
def pin(path):
 path=Path(path).resolve();h=hashlib.sha256();n=0
 with path.open('rb')as f:
  for block in iter(lambda:f.read(1<<20),b''):n+=len(block);h.update(block)
 return dict(path=str(path),bytes=n,sha256=h.hexdigest())
def checked(ref):assert pin(ref['path'])==ref,'PIN_DRIFT';return Path(ref['path'])
def doc(path):return json.loads(Path(path).read_bytes())
def save(path,value):
 with Path(path).open('x')as f:json.dump(value,f,indent=2)
 return pin(path)
def load(path,name):
 s=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m

def preflight():
 p=doc(H/'PLAN.json')
 for ref in p['source_pins']+doc(H/'CODE_RELEASE.json')['pins']:checked(ref)
 assert p['native']==NATIVE and p['day']==DAY and len(p['sources'])==77 and p['component_keys']==107 and p['rss_cap']==1<<30 and p['threads']==2
 return p

def compute():
 p=preflight();selection=doc(H/'ROOT_COMPUTE_SELECTION.json');assert selection['status']=='ROOT_EXPLICIT_FULL77_JAN2_RECURSIVE_SINK_START'and selection['plan']==pin(H/'PLAN.json')and selection['code_release']==pin(H/'CODE_RELEASE.json')
 assert not(H/'output').exists()and not(H/'RECURSIVE_RESULT.json').exists(),'NO_RETRY_OR_RECOMPUTE_PARTIALS'
 # Exact already-adopted finite helper supplies original read-only C94/request/calendar context,
 # but prepare/compute of the finite helper are NEVER invoked.
 helper=load(G/'technical_finite_first8_preparation_v1/recover.py','_recursive_original_context_only')
 oldplan,production,annual,base,req,spec,oracle,targets,batch,core,catalog,cal,raw,boundary,windows=helper.context()
 assert oldplan['day']==DAY and req['rss_cap']==1<<30 and req['output_cap']==p['output_cap']and req['chunk_days']==req['endpoint_block']==4
 source=G/'technical_recursive_source_sink_candidate_v1';scalar_observer=load(source/'observer.py','_jan2_original_scalar_observer').scalar_observer
 observe=scalar_observer(H/'SOURCE_EVENTS.jsonl');observe('runtime_enter',None,DAY,0)
 batch,c,rt,frame=base.runtime(req);api=rt[2];observe('runtime_return',None,DAY,0);sources=[s for s in rt[5]if s in api.engine.seeds]
 assert sources==p['sources']and len(sources)==77 and set(sources)==set(api.engine.seeds),'EXACT_ORIGINAL_FULL77_ORDER_NOT_SUBSET'
 provenance=dict(origin=api.origin,snapshot=req['snapshot'],calendar_id=api.origin_prefix+'CAL_'+req['calendar']['sha256'],open_projection_sha=req['native_index']['sha256'],base_supply_sha=req['input_manifest_sha256'])
 observe('cache_rows_enter',None,DAY,len(raw))
 obs,opening=rt[3].cache_rows(raw,NATIVE,(cal[0]['date'],targets[NATIVE][-1]),api,origin=api.origin);del raw
 observe('cache_rows_return',None,DAY,len(obs))
 view,slots,visible,opens=annual.PRODUCER.clip(boundary,cal,obs,opening,windows,DAY)
 SourceSink=load(source/'sink.py','_jan2_frozen_source_sink').SourceSink;bind=load(source/'adapter.py','_jan2_frozen_recursive_sink_adapter').bind
 sys.path.insert(0,str(G/'technical_daily_compact_assembly_candidate_v4'));from bounded_reader import Reader
 sys.path.insert(0,str(G.parent/'本地自动流水线_2026-12-03/technical_adapter/price265_full_native_adapter_v1'));sys.path.insert(0,str(G.parent/'本地自动流水线_2026-12-03/tech265_capacity_checkpoint_wire_v2'));import compact;from wire_book import WireBook
 expected={(DAY,'SHARADAR:109467',s['source_id'],component)for s in catalog['sources']if s['source_id']in sources for component in s['components']};assert len(expected)==107
 root=H/'output';root.mkdir();canonical=SourceSink(c,root/'canonical_sources',expected);window_ref=p['window'];window=c.Window(c.table_from_pin(window_ref,'window',16<<20));book=WireBook(c);reader=Reader(compact);groups=[];encoded=0;logical=window.arrow_bytes;declared=window.arrow_bytes
 def guard():
  used=sum(f.stat().st_size for f in H.rglob('*')if f.is_file());assert used<=req['output_cap']and shutil.disk_usage(H).free>=req['disk_reserve'],'ORIGINAL_TOTAL_OUTPUT_CAP_AND_RESERVE'
 def sink(sid,day,rows):
  nonlocal encoded,logical,declared
  guard();assert day==DAY and len(groups)<77;core.validate_rows(rows,catalog,{})
  canonical(sid,day,rows)
  # Same original source-group storage steps; no alternative codec/math/reader.
  tables,digest=c.encode(sorted(rows,key=lambda r:tuple(r[k]for k in c.KEY)),window);packed=book.pack(tables);folder=root/f'group_{len(groups):03}';folder.mkdir();refs={name:c.write_parquet(folder/(name+'.parquet'),t)for name,t in packed.items()};encoded+=sum(r['bytes']for r in refs.values());states=dict(Counter(r['status']for r in rows));cm=dict(keys=len(rows),canonical=digest,states=states,tables=refs,window=window_ref,source_group=dict(kind='recursive',sources=[sid]),partial_scope_not_full_day=True);del tables,packed
  got,_=reader(c,cm,folder,book,window,absorb=False);event=reader.events[-1];logical+=event['full_expanded_arrow_bytes']-window.arrow_bytes;declared+=event['declared_compact_plus_window']-window.arrow_bytes
  assert len(got)==len(rows)and encoded<=128<<20 and logical<=128<<20 and declared<=128<<20,'AGGREGATE_WHOLE_RECURSIVE107_READER_LIMIT_NOT_PER_SOURCE'
  ref=save(folder/'COMMIT.json',cm);groups.append(dict(source_id=sid,commit=ref));guard()
 from types import MethodType
 original_prepare=api.prepare
 def prepare(instance,*args,**kwargs):
  observe('prepare_enter',None,DAY,0)
  try:answer=original_prepare(*args,**kwargs)
  except BaseException:
   observe('prepare_error',None,DAY,0);raise
  observe('prepare_return',None,DAY,len(answer.context.rows));return answer
 api.prepare=MethodType(prepare,api)
 original=annual.PRODUCER.recursive_dispatch(base);run=bind(original,sink,observe)
 # Exact original annual scope/pool protocol, including full boundary and clipped endpoint check.
 scope=annual.MATCH.candidate.endpoint_scope(api,boundary,provenance,annual.PROFILE)
 with annual.MATCH.candidate.using_reuse(api,scope)as pool:
  pool.require_scope(annual.MATCH.candidate.endpoint_scope(api,view,provenance,annual.PROFILE))
  result=run(api,view,slots,visible,opens,provenance,[spec['appointments'][DAY]],sources,stc_profile=annual.PRODUCER.STC_PROFILE)
 # Ended the original reuse context; no live cache or pool is cleared.
 observe('full77_pool_context_exit',None,DAY,len(pool.trajectories));del pool
 assert result['complete']is True and result['sources']==77 and {tuple(k)for k in result['keys']}=={(k[0],k[2],k[3])for k in expected}and len(groups)==77
 guard();canonical_ready=canonical.finish(result)
 # Restore all groups in original creation order because assets may reference predecessors.
 qa=load(G/'technical_27_2024_firstblock_qa_v1/qa.py','_recursive_jan2_original_sample_helpers');entry,_,_,_,_,_,checker,_=qa.metadata_dependencies();samples={tuple(x['key']):x for x in oracle['expected_rows']+oracle['stc_expected_rows']if x['key'][0]==DAY and x['key'][1]=='SHARADAR:109467'and x['key'][2]in sources};assert sorted(map(list,samples))==p['original_gold_keys']and len(samples)==3
 deps={tuple(x['key']):x['ordered_close_role_dependencies']for x in doc(checked(oracle['ordered_dependencies']))if tuple(x['key'])in samples};found=set();visit_sample,visitor_ast=qa.original_visit(entry,samples,deps,oracle,checker,found);cold=WireBook(c);cold_reader=Reader(compact);seen=set();counts=Counter();rawtypes=Counter()
 def visit(row):
  key=tuple(row[k]for k in c.KEY);assert key in expected and key not in seen;seen.add(key);core.validate_rows([row],catalog,{});visit_sample(row);counts[row['status']]+=1;rawtypes[str(c.raw_payload(row)[0])]+=1
 for group in groups:
  cm=doc(checked(group['commit']));cold_reader(c,cm,Path(group['commit']['path']).parent,cold,window,absorb=True,visit=visit)
 cold_logical=window.arrow_bytes+sum(e['full_expanded_arrow_bytes']-window.arrow_bytes for e in cold_reader.events);cold_declared=window.arrow_bytes+sum(e['declared_compact_plus_window']-window.arrow_bytes for e in cold_reader.events)
 assert seen==expected and found==set(samples)and cold_logical==logical and cold_declared==declared and max(cold_logical,cold_declared,encoded)<=128<<20
 guard();return dict(status='RECURSIVE77_JAN2_FULL107_SINK_READER_AND_ORIGINAL3_QA_NOT_FULL265_OR_YEAR',pid=os.getpid(),sources=77,keys=107,day=DAY,states=dict(counts),raw_types=dict(rawtypes),groups=groups,canonical_ready=canonical_ready,original_samples=3,original_gold_keys=p['original_gold_keys'],differences=0,original_visitor_ast=visitor_ast,ast_proof=run._source_sink_proof,whole128MiB=dict(encoded_bytes=encoded,logical_bytes=logical,declared_bytes=declared,window_counted_once=True),full265_complete=False,fourday_complete=False,year_complete=False,formal_credit=0)

def main():
 assert sys.argv[1:]==['compute',TASK],'EXPLICIT_COMPUTE_TASK_ONLY';r=compute();save(H/'RECURSIVE_RESULT.json',r)
 p=doc(H/'PLAN.json');assert sum(f.stat().st_size for f in H.rglob('*')if f.is_file())<=p['output_cap'],'FINAL_TOTAL_OUTPUT_CAP'
 print(json.dumps(r))
if __name__=='__main__':main()
