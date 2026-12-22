"""Deferred three-date numerical sink and separate cold storage; no action on import."""
from pathlib import Path
from collections import Counter
from datetime import datetime
from types import MethodType
import importlib.util,json,sys,os,hashlib,gzip,shutil
H=Path(__file__).resolve().parent;G=H.parent;S=G/'technical_recursive_source_sink_candidate_v1';TASK='recursive77.109467.block248.three_dates'
def pin(path):
 path=Path(path).resolve();h=hashlib.sha256();n=0
 with path.open('rb')as f:
  for block in iter(lambda:f.read(1<<20),b''):n+=len(block);h.update(block)
 return dict(path=str(path),bytes=n,sha256=h.hexdigest())
def checked(ref):assert pin(ref['path'])==ref,'PIN_DRIFT';return Path(ref['path'])
def doc(path):return json.loads(Path(path).read_bytes())
def save(path,value):
 with path.open('x')as f:json.dump(value,f,indent=2)
 return pin(path)
def load(path,name):
 s=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m

def preflight():
 p=doc(H/'PLAN.json')
 for ref in p['source_pins']+p['contributing_output_payloads']+doc(H/'CODE_RELEASE.json')['pins']:checked(ref)
 assert p['days']==['2024-12-30','2024-12-27','2024-12-26']and len(p['sources'])==77 and p['keys']==321 and p['original_numeric_samples']==0
 assert p['rss_cap']==1<<30 and p['threads']==2 and p['output_cap']==268435456
 return p

def guard(p):
 # Count this bundle and all adopted output payloads contributing to the future block once.
 files={str(f.resolve()):f.stat().st_size for f in H.rglob('*')if f.is_file()}
 for ref in p['contributing_output_payloads']:files[ref['path']]=Path(ref['path']).stat().st_size
 used=sum(files.values());assert used<=p['output_cap']and shutil.disk_usage(H).free>=p['disk_reserve'],'SHARED_256MIB_OUTPUT_BUDGET_OR_DISK_RESERVE'
 return used

def selection(kind,p):
 r=doc(H/'ROOT_SELECTION.json');assert r['status']=='ROOT_EXPLICIT_BLOCK248_THREE_DATE_RECURSIVE_PHASES'and kind in r['phases']and r['plan']==pin(H/'PLAN.json')and r['code_release']==pin(H/'CODE_RELEASE.json')

def compute(p):
 selection('compute',p);assert not(H/'canonical').exists(),'PARTIALS_PRESERVED_NO_RECOMPUTE_RETRY';guard(p)
 helper=load(G/'technical_finite_first8_preparation_v1/recover.py','_block248_original_context_only')
 _,_,annual,base,req,spec,oracle,targets,batch,core,catalog,cal,raw,boundary,windows=helper.context()
 observer=load(S/'observer.py','_block248_scalar_observer').scalar_observer(H/'SOURCE_EVENTS.jsonl');observer('runtime_enter',None,None,0)
 batch,c,rt,frame=base.runtime(req);api=rt[2];observer('runtime_return',None,None,0)
 sources=[s for s in rt[5]if s in api.engine.seeds];assert sources==p['sources']and len(sources)==77
 provenance=dict(origin=api.origin,snapshot=req['snapshot'],calendar_id=api.origin_prefix+'CAL_'+req['calendar']['sha256'],open_projection_sha=req['native_index']['sha256'],base_supply_sha=req['input_manifest_sha256'])
 obs,opening=rt[3].cache_rows(raw,109467,(cal[0]['date'],targets[109467][-1]),api,origin=api.origin);del raw
 old_prepare=api.prepare
 def prepare(instance,*args,**kwargs):
  observer('prepare_enter',None,current_day[0],0)
  try:result=old_prepare(*args,**kwargs)
  except BaseException:observer('prepare_error',None,current_day[0],0);raise
  observer('prepare_return',None,current_day[0],len(result.context.rows));return result
 api.prepare=MethodType(prepare,api);SourceSink=load(S/'sink.py','_block248_original_source_sink').SourceSink;bind=load(S/'adapter.py','_block248_full77_sink_adapter').bind
 root=H/'canonical';root.mkdir();days=[];current_day=[None];scope=annual.MATCH.candidate.endpoint_scope(api,boundary,provenance,annual.PROFILE)
 # Same runtime/API/pool for all dates; original latest-first endpoint order.
 with annual.MATCH.candidate.using_reuse(api,scope)as pool:
  for day in p['days']:
   current_day[0]=day;view,slots,visible,opens=annual.PRODUCER.clip(boundary,cal,obs,opening,windows,day)
   pool.require_scope(annual.MATCH.candidate.endpoint_scope(api,view,provenance,annual.PROFILE))
   expected={(day,'SHARADAR:109467',s['source_id'],component)for s in catalog['sources']if s['source_id']in sources for component in s['components']};sink=SourceSink(c,root/day,expected)
   def save_source(sid,when,rows):
    guard(p);sink(sid,when,rows);guard(p)
   run=bind(annual.PRODUCER.recursive_dispatch(base),save_source,observer);before=dict(pool.counts);result=run(api,view,slots,visible,opens,provenance,[spec['appointments'][day]],sources,stc_profile=annual.PRODUCER.STC_PROFILE)
   assert result['complete']is True and result['sources']==77 and {tuple(k)for k in result['keys']}=={(k[0],k[2],k[3])for k in expected}
   manifest=sink.finish(result);after=dict(pool.counts);record=dict(day=day,keys=107,manifest=manifest,cache_before=before,cache_after=after,trajectory_count=len(pool.trajectories),numeric_scope_sha256=result['candidate_scope_sha256'],ast_proof=run._source_sink_proof,original_numeric_samples=0)
   ref=save(H/(day+'.DAY_NUMERICAL_SINK.json'),record);days.append(dict(day=day,receipt=ref));guard(p)
 # No cold Book, Reader or original QA module is constructed in the active numerical phase.
 return dict(status='THREE_DATES_RECURSIVE321_CANONICAL_SINK_COMPLETE_PENDING_COLD_STORAGE_NOT_FULL_BLOCK',pid=os.getpid(),days=days,keys=321,original_numeric_samples=0,same_runtime_and_pool=True,book_constructed=False,cold_QA_called=False,full265_complete=False,fourday_complete=False,formal_credit=0)

def storage(p):
 selection('storage',p);phase=H/'native'/TASK;l=doc(phase/'compute.launch.json');e=doc(phase/'compute.exit.json');r=doc(H/'NUMERICAL_RESULT.json')
 assert e['source']=='OWN_SUBPROCESS_WAIT'and e['native_exit']==0 and e['reason']is None and e['pid']==l['pid']==r['pid']and e['identity']==l['identity']and e['peak_sampled_rss']<=1<<30
 sys.path.insert(0,str(G.parent/'本地自动流水线_2026-12-03/scheduler_v2'));from processes import process_identity
 assert process_identity(l['pid'])is None,'NUMERICAL_PROCESS_MUST_BE_GONE_BEFORE_COLD_QA';assert not(H/'stored').exists(),'NO_STORAGE_RETRY_OVERWRITE';guard(p)
 qa=load(G/'technical_27_2024_firstblock_qa_v1/qa.py','_block248_original_metadata_QA_only');entry,compact,base,core,c,catalog,checker,proof=qa.metadata_dependencies();sys.path.insert(0,str(G/'technical_daily_compact_assembly_candidate_v4'));from bounded_reader import Reader;from wire_book import WireBook
 window_ref=p['window'];window=c.Window(c.table_from_pin(window_ref,'window',16<<20));book=WireBook(c);reader=Reader(compact);out=H/'stored';out.mkdir();groups=[];expected=set();encoded=0;logical=window.arrow_bytes;declared=window.arrow_bytes
 target=doc(checked(p['targets']));apps={a['observation_session']:a for a in target['appointments']}
 for dayrecord in r['days']:
  day=doc(checked(dayrecord['receipt']));assert day['day']in p['days'];manifest=doc(checked(day['manifest']))
  for item in manifest['entries']:
   source=doc(checked(item['ready']));rows=[]
   with gzip.open(checked(source['spool']),'rb')as f:
    for line in f:
     row=json.loads(line);assert c.fiscal.line(row)==line;core.validate_rows([row],catalog,{});key=tuple(row[k]for k in c.KEY);assert key[0]==day['day']and key[1]=='SHARADAR:109467'and key[2]==item['source_id']and key not in expected;expected.add(key);rows.append(row)
   tables,digest=c.encode(rows,window);packed=book.pack(tables);folder=out/f'group_{len(groups):03}';folder.mkdir();refs={name:c.write_parquet(folder/(name+'.parquet'),table)for name,table in packed.items()};cm=dict(keys=len(rows),canonical=digest,states=dict(Counter(x['status']for x in rows)),tables=refs,window=window_ref,partial_recursive_scope=True,source_group=dict(day=day['day'],source_id=item['source_id']));del rows,tables,packed
   reader(c,cm,folder,book,window,absorb=False);event=reader.events[-1];encoded+=sum(x['bytes']for x in refs.values());logical+=event['full_expanded_arrow_bytes']-window.arrow_bytes;declared+=event['declared_compact_plus_window']-window.arrow_bytes
   assert max(encoded,logical,declared)<=128<<20,'RECURSIVE321_AGGREGATE_READER_LIMIT_NOT_PER_SOURCE';groups.append(dict(commit=save(folder/'COMMIT.json',cm),canonical_source=source['spool']));guard(p)
 full_expected={(day,'SHARADAR:109467',s['source_id'],component)for day in p['days']for s in catalog['sources']if s['source_id']in p['sources']for component in s['components']};assert expected==full_expected and len(expected)==321 and len(groups)==231
 # Cold restoration in the exact creation chain; rowwise equality to each canonical source.
 cold=WireBook(c);cold_reader=Reader(compact);seen=set();states=Counter()
 for item in groups:
  cm=doc(checked(item['commit']));source=gzip.open(checked(item['canonical_source']),'rb')
  def visit(row):
   line=next(source);assert c.fiscal.line(row)==line;key=tuple(row[k]for k in c.KEY);assert key in expected and key not in seen;seen.add(key);core.validate_rows([row],catalog,{});assert row['origin']=='REAL'and row['native_security_id']==109467 and row['source_namespace_id']==1;app=apps[key[0]];assert row['signal_available_at']==app['score_at']and row['qualification_asof_at']==app['qualification_asof_at'];assert row['latest_input_available_at']is None or datetime.fromisoformat(row['latest_input_available_at'])<=datetime.fromisoformat(row['signal_available_at']);c.raw_payload(row);states[row['status']]+=1
  try:cold_reader(c,cm,Path(item['commit']['path']).parent,cold,window,absorb=True,visit=visit);assert source.read()==b''
  finally:source.close()
 assert seen==expected and window.arrow_bytes+sum(x['full_expanded_arrow_bytes']-window.arrow_bytes for x in cold_reader.events)==logical
 guard(p);return dict(status='THREE_DATES_RECURSIVE321_COLD_GROUP_STRUCTURE_VERIFIED_ZERO_ORIGINAL_GOLD_NOT_FULL_BLOCK',pid=os.getpid(),keys=321,groups=groups,states=dict(states),original_numeric_samples=0,recursive_union_budget=dict(encoded_bytes=encoded,logical_bytes=logical,declared_bytes=declared,window_once=True,limit=128<<20),shared_output_bytes=guard(p),full_block_aggregate_checked=False,next_required_full_block_keys=1264,full265_complete=False,fourday_complete=False,formal_credit=0)

def main():
 assert len(sys.argv)==3 and sys.argv[1]in ['compute','storage']and sys.argv[2]==TASK;kind=sys.argv[1];p=preflight();r=globals()[kind](p);save(H/('NUMERICAL_RESULT.json'if kind=='compute'else'STORAGE_RESULT.json'),r);guard(p);print(json.dumps(r))
if __name__=='__main__':main()
