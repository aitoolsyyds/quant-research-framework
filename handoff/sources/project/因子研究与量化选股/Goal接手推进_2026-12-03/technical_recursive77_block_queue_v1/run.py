"""One deterministic lane: full-history one-date original compute, cold0, then full original block merge."""
from pathlib import Path
import sys,os,json,ast,fcntl,time,datetime
for key in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','ARROW_NUM_THREADS','VECLIB_MAXIMUM_THREADS']:os.environ[key]='2'
import api,lifecycle,time_budget
H=api.H;G=api.G
sys.path.insert(0,str(G.parent/'本地自动流水线_2026-12-03/scheduler_v2'));from processes import process_identity,group_rss

def phase(scope,p,kind):
 allocation=time_budget.remaining(scope,p,kind);root=scope/'native'/p['task'];root.mkdir(parents=True,exist_ok=True);argv=[str(G.parents[1]/'.venv-qlib/bin/python'),'-B','-u',str(scope/'recover.py'),kind,p['task']];allocation.update(threads=2,expected_argv=argv,original_supervisor=api.pin(G/'fiscal_partial_recovery/supervise.py'),release=api.pin(H/'RELEASE.json'));binding=api.save(root/(kind+'.time_budget.json'),allocation);source=G/'fiscal_partial_recovery/supervise.py';m=api.load(source,'_daily_block_original_supervisor');m.HERE=scope;text=ast.get_source_segment(source.read_text(),next(n for n in ast.parse(source.read_text()).body if isinstance(n,ast.FunctionDef)and n.name=='phase'));edits=[("cap=(3 if kind=='compute' else 2)*(1<<30)",'cap=1<<30'),('rss=group_rss().get(child.pid,0)','rss=group_rss().get(child.pid,0)+CURRENT_SUPERVISOR_RSS()'),('if rss>cap or time.monotonic()-start>7200 or log.tell()>16*(1<<20):','if rss>cap or OUTPUT_BYTES()>256<<20 or time.monotonic()-start>PHASE_TIMEOUT_SECONDS or log.tell()>16*(1<<20):')]
 for old,new in edits:assert text.count(old)==1;text=text.replace(old,new)
 obs=api.load(G/'technical_27_2024_memory_candidate_v1/observe.py','_daily_block_rss');m.CURRENT_SUPERVISOR_RSS=obs.current_rss;m.PHASE_TIMEOUT_SECONDS=allocation['remaining_seconds'];m.OUTPUT_BYTES=lambda:api.total_bytes(p);exec(compile(text,str(source)+':original_total1GiB_daily_same_year256','exec'),vars(m));start=time.monotonic()
 try:m.phase(p['task'],kind)
 finally:
  elapsed=time.monotonic()-start;exitpath=root/(kind+'.exit.json');exitref=api.pin(exitpath)if exitpath.exists()else None;e=api.doc(exitpath)if exitref else None
  if e is not None:assert type(e['native_exit'])is int and e['source']=='OWN_SUBPROCESS_WAIT'and time_budget.number(e['seconds'])
  api.save(root/(kind+'.time_charge.json'),dict(block=p['id'],lane=allocation['lane'],seconds=e['seconds']if e else elapsed,source='OWN_SUBPROCESS_WAIT'if e else'OBSERVED_SUPERVISOR_WALL_NATIVE_EXIT_UNKNOWN',native_exit=exitref,time_binding=binding,stage=kind))

def native(scope,p,kind,resultname):
 root=scope/'native'/p['task'];l=api.doc(root/(kind+'.launch.json'));e=api.doc(root/(kind+'.exit.json'));r=api.doc(scope/resultname);allocation=api.doc(root/(kind+'.time_budget.json'));time_budget.validate(l,e,[str(G.parents[1]/'.venv-qlib/bin/python'),'-B','-u',str(scope/'recover.py'),kind,p['task']],allocation);assert type(e['native_exit'])is int and e['source']=='OWN_SUBPROCESS_WAIT'and e['native_exit']==0 and e['reason']is None and e['pid']==l['pid']==r['pid']and e['identity']==l['identity']and l['rss_cap']==1<<30 and e['peak_sampled_rss']<=1<<30;assert l['argv']==[str(G.parents[1]/'.venv-qlib/bin/python'),'-B','-u',str(scope/'recover.py'),kind,p['task']];assert process_identity(e['pid'])!=tuple(e['identity']);return dict(launch=api.pin(root/(kind+'.launch.json')),exit=api.pin(root/(kind+'.exit.json')))

def resolve_daily(scope,accepted):
 block=scope.parents[1];proof=block/'DAILY_CONSOLIDATION_PROOF.json'
 if not proof.exists():return dict(kind='CURRENT_DAILY_SOURCE',commit=accepted['commit'])
 document=api.doc(proof);cleanup=api.doc(block/'DAILY_CONSOLIDATION_CLEANUP.json');assert cleanup['proof']==api.pin(proof)and cleanup['merged']==document['block']and cleanup['all_removed']is True;assert cleanup['removed_new_tables']==[ref for item in document['retired']for ref in item['tables']];assert all(Path(ref['path']).is_relative_to(block/'days'/item['day']/'stored')for item in document['retired']for ref in item['tables'])
 retired=next(x for x in document['retired']if x['day']==scope.name);assert retired['commit']==accepted['commit']and retired['represented_by']==document['block'];assert Path(document['block']['path'])==block/'stored/COMMIT.json';merged=api.doc(api.checked(document['block']));full,_=api.scope(block,False);assert merged['keys']==full['keys']and merged['asset_parent_commits']==api.doc(block/'CHAIN_INPUT.json')['commits']
 for ref in merged['tables'].values():api.checked(ref)
 assert all(not Path(ref['path']).exists()for ref in retired['tables'])
 return dict(kind='LOSSLESSLY_CONSOLIDATED_DAILY_INTERMEDIATE_NOT_DIRECTLY_READABLE',source=accepted['commit'],physical_source_required=False,represented_by=document['block'],proof=api.pin(proof),cleanup=api.pin(block/'DAILY_CONSOLIDATION_CLEANUP.json'))

def accepted_day(scope,p):
 a=api.doc(scope/'DAY_ACCEPTED.json');resolve_daily(scope,a);assert a['native']=={k:native(scope,p,k,n)for k,n in [('compute','NUMERICAL_RESULT.json'),('storage','STORAGE_RESULT.json')]};api.checked(a['commit']);api.checked(a['cleanup']);return a

def advance_day(scope,p,chain):
 if(scope/'DAY_ACCEPTED.json').exists():return accepted_day(scope,p)
 assert not(scope/'native').exists(),'FAILED_OR_PARTIAL_NATIVE_NO_AUTO_RETRY';api.save(scope/'CHAIN_INPUT.json',dict(commits=chain));phase(scope,p,'compute');compute=native(scope,p,'compute','NUMERICAL_RESULT.json');phase(scope,p,'storage');storage=native(scope,p,'storage','STORAGE_RESULT.json');r=api.doc(scope/'STORAGE_RESULT.json');assert r['keys']==107 and r['original_numeric_samples']==len(p['original_gold_keys']);cleanup=lifecycle.archive_and_cleanup(scope,r)
 return_record=dict(day=p['days'][0],keys=107,commit=r['commit'],native=dict(compute=compute,storage=storage),cleanup=cleanup,original_samples=r['original_numeric_samples']);api.save(scope/'DAY_ACCEPTED.json',return_record);return return_record

def main():
 assert sys.argv[1:]in[['preflight'],['pilot'],['continue']];mode=sys.argv[1];rows=api.index()['scopes'];assert rows[0]['id']=='block_244';rows=rows[1:]
 if mode=='preflight':
  for row in rows:
   p,_=api.scope(H/'scopes'/row['id'],False);assert p['keys']==107*len(p['days'])
  print('61_REMAINING_ORIGINAL_BLOCKS_DATE_VIEWS_METADATA_ONLY');return
 api.control();selected=rows[:1]if mode=='pilot'else rows;chain=api.initial_chain();records=[]
 with(H/'queue.lock').open('a')as lock:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB);api.save(H/('STARTED_'+str(time.time_ns())+'.json'),dict(at=datetime.datetime.now(datetime.timezone.utc).isoformat(),pid=os.getpid(),identity=process_identity(os.getpid()),argv=sys.argv,mode=mode,selected_blocks=[x['id']for x in selected],release=api.pin(H/'RELEASE.json'),formula_changed=False,formal_credit=0))
  try:
   for row in selected:
    scope=H/'scopes'/row['id'];p,_=api.scope(scope);done=scope/'BLOCK_ACCEPTED.json'
    if done.exists():
     a=api.doc(done);cm=api.doc(api.checked(a['commit']));assert a['keys']==p['keys']and a['original_samples']==len(p['original_gold_keys']);native(scope,p,'merge','BLOCK_STORAGE_RESULT.json');[api.checked(ref)for ref in cm['tables'].values()];chain.append(a['commit']);records.append(a);continue
    assert not(scope/'native').exists(),'FAILED_BLOCK_MERGE_PRESERVED';api.save(scope/'CHAIN_INPUT.json',dict(commits=chain));daily=[];daychain=chain.copy()
    for day in p['days']:
     folder=scope/'days'/day;view,_=api.view(folder);record=advance_day(folder,view,daychain);daily.append(record);daychain.append(record['commit'])
    phase(scope,p,'merge');merged=native(scope,p,'merge','BLOCK_STORAGE_RESULT.json');r=api.doc(scope/'BLOCK_STORAGE_RESULT.json');assert r['keys']==p['keys']and r['original_numeric_samples']==len(p['original_gold_keys'])and r['full_block_capacity']['full_block_keys']==316*len(p['original_dates'])
    # Daily storage is now represented by the exact independently cold-checked merged block.
    retired=[]
    for d in daily:
     cm=api.doc(api.checked(d['commit']));retired.append(dict(day=d['day'],commit=d['commit'],tables=list(cm['tables'].values()),represented_by=r['commit']))
    intent=api.save(scope/'DAILY_CONSOLIDATION_PROOF.json',dict(status='ALL_DAILY_COLD0_AND_FINAL_BLOCK_COLD0_IDENTICAL_ROWS',daily=daily,retired=retired,merged=merged,block=r['commit'],retired_sources_are_not_current_physical_table_pins=True,old_source_tables_deleted=False))
    for item in retired:
     for ref in item['tables']:api.checked(ref);assert Path(ref['path']).is_relative_to(scope/'days'/item['day']/'stored'),'ONLY_THIS_NEW_DAILY_STORAGE_CAN_BE_RETIRED'
    for item in retired:
     for ref in item['tables']:Path(ref['path']).unlink()
    api.save(scope/'DAILY_CONSOLIDATION_CLEANUP.json',dict(status='ONLY_NEW_DAILY_TABLES_REPLACED_BY_LOSSLESS_MERGED_STORAGE',proof=intent,merged=r['commit'],removed_new_tables=[ref for item in retired for ref in item['tables']],all_removed=all(not Path(ref['path']).exists()for item in retired for ref in item['tables']),old_production_or_failure_files_deleted=False));a=dict(block=p['id'],keys=p['keys'],commit=r['commit'],original_samples=r['original_numeric_samples'],merge_native=merged,source_consolidation=intent,formula_recomputed_old_passed=False,formal_credit=0);api.save(done,a);chain.append(a['commit']);records.append(a);api.annual_guard(p);api.save(H/('PROGRESS_%02d.json'%len(records)),dict(completed_blocks=len(records),keys=sum(x['keys']for x in records),formal_credit=0))
   api.save(H/('PILOT_TERMINAL.json'if mode=='pilot'else'TERMINAL.json'),dict(status='SELECTED_ORIGINAL_BLOCKS_DATE_COLD_AND_FULL_MERGE0_WAIT_ROOT_FINAL_YEAR_QA',records=records,remaining_original_gold_keys=sum(len(x['samples'])for x in selected),formal_credit=0))
  except BaseException as e:
   if not(H/'FAILED.json').exists():api.save(H/'FAILED.json',dict(error=repr(e),no_auto_retry=True))
   raise
if __name__=='__main__':main()
