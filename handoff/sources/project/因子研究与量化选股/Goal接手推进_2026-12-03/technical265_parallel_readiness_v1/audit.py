"""Bounded metadata/identity only. Does not launch, compute, or change original owners."""
from pathlib import Path
import importlib.util,json,subprocess,fcntl,sys,hashlib,datetime
H=Path(__file__).resolve().parent;G=H.parent;R=G/'technical_recursive77_recovery_queue_v3';sys.path.insert(0,str(R));import api
sys.path.insert(0,str(G.parent/'本地自动流水线_2026-12-03/scheduler_v2'));from processes import process_identity

def write(name,value):
 p=H/name
 with p.open('x')as f:json.dump(value,f,ensure_ascii=False,indent=2);f.write('\n')
 return api.pin(p)
def lock_probe(path):
 if not path.exists():return dict(path=str(path),exists=False,held=False,created=False)
 with path.open('r')as f:
  try:fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB)
  except BlockingIOError:return dict(path=str(path),exists=True,held=True,created=False)
  fcntl.flock(f,fcntl.LOCK_UN)
 return dict(path=str(path),exists=True,held=False,created=False)
def owners():
 matches=[]
 for line in subprocess.check_output(['ps','-Ao','pid=,ppid=,stat=,etime=,rss=,command='],text=True).splitlines():
  if str(G)+'/technical'not in line:continue
  parts=line.strip().split(None,5);pid=int(parts[0]);matches.append(dict(pid=pid,ppid=int(parts[1]),state=parts[2],elapsed=parts[3],rss_kib=int(parts[4]),argv_observed=parts[5],identity=process_identity(pid)))
 return matches

def main():
 release=api.doc(R/'RELEASE.json');assert api.pin(R/'RELEASE.json')['sha256']=='daa5b325cc9f819cca00489cb2cc1057cb836f047ea95fb33a895c29319158fb'
 for ref in release['pins']:api.checked(ref)
 p,row=api.scope(R/'scopes/block_244',False);ns,proof=api.bound(R/'scopes/block_244',False);budget=api.annual_guard(p);idx=api.index();rec=api.inspection();live=owners();locks=[lock_probe(R/'QUEUE.lock')]
 assert len(idx['scopes'])==62 and sum(x['keys']for x in idx['scopes'])==26429 and p['keys']==428
 assert not any((R/'scopes'/r['id']/'native').exists()or(R/'scopes'/r['id']/'canonical').exists()or(R/'scopes'/r['id']/'stored').exists()for r in idx['scopes']),'NEW_CANDIDATE_MUST_STILL_BE_UNSTARTED'
 assert rec['sources']==69 and rec['keys']==94 and rec['failed_native_exit']==-15
 old=api.doc(rec['old_compute_launch']['path']);oldexit=api.doc(rec['old_compute_exit']['path']);assert oldexit['native_exit']==-15 and old['pid']==oldexit['pid']and old['identity']==oldexit['identity'];old_identity_now=process_identity(old['pid']);assert old_identity_now!=old['identity'],'OLD_FAILED_COMPUTE_STILL_LIVE'
 forbidden=[x for x in live if str(R)in x['argv_observed']or '109467' in x['argv_observed']];assert not forbidden and not any(x['held']for x in locks),'OVERLAPPING_PRODUCTION_OR_LOCK'
 queues=[]
 for name in ['technical_generic_execution_queue_v1','technical_incremental_bucket08_queue_v1','technical_bucket44_future_year_queue_v2']:
  for lane in [0,1]:
   base=G/name/f'lane_{lane}/attempts'
   if not base.exists():continue
   attempts=sorted(x for x in base.iterdir()if x.is_dir())
   if not attempts:continue
   a=attempts[-1];start=api.doc(a/'STARTED.json');terminal=api.doc(a/'TERMINAL.json')if(a/'TERMINAL.json').exists()else None
   failures=[]
   for item in (terminal or {}).get('failures',[]):
    error=item.get('error','');failures.append(dict(scope=item.get('scope_id'),kind=item.get('status'),canonical_path_observed='CANONICAL_PERMITTED_ARTIFACT'in error,native_phase_failure_observed='native phase failed'in error))
   queues.append(dict(owner=name,lane=lane,start=api.pin(a/'STARTED.json'),pid=start['pid'],recorded_identity=start['identity'],identity_now=process_identity(start['pid']),terminal=api.pin(a/'TERMINAL.json')if terminal else None,status=(terminal or {}).get('status','NO_TERMINAL_NOT_SUCCESS'),passed=len((terminal or {}).get('passed',[])),failures=failures,auto_restart=False))
 split=api.doc(G/'technical_27_30_single_lane_v1/PLAN.json');ns2=api.doc(G/'technical_ns2_remaining_queue_v1/TERMINAL.json')
 packages=[dict(id='TECH-RECURSIVE-109467-2024',subtodo='02-06/递归77与69source复用及小scope索引',state='CODE_METADATA_PREFLIGHT_READY_WAIT_ROOT_PILOT',owner=str(R),native_year=[109467,2024,1],pilot='block_244',pilot_keys=428,inherited_sources=69,inherited_keys=94,remaining_first_day_sources=8,remaining_first_day_keys=13,year_pending_dates=247,year_pending_keys=26429,exclusive_annual_budget=True,parallel_boundary='independent native-year only; no concurrent blocks sharing same annual budget or original Reuse runtime'),dict(id='TECH-NS2-FOUR-REUSE',subtodo='02-06/全历史产出与重复范围对账',state='EXISTING_CHECKED_OUTPUTS_REUSE_ONLY_NOT_RECOMPUTE',owner=str(G/'technical_ns2_production_candidate_v3'),scopes=[[27,2024,2,641563],[27,2025,2,641563],[30,2024,2,641950],[30,2025,2,641950]],first_keys=51192,remaining_three_keys=ns2['keys'],remaining_three_samples=ns2['samples'],formal_credit=0),dict(id='TECH-27-30-NS1-SPLIT',subtodo='02-06/其他证券年份与桶',state='EXISTING_FROZEN_QUEUE_OWNER_ORPHAN_NEEDS_EXACT_NATIVE_RECONCILIATION',owner=str(G/'technical_27_30_single_lane_v1'),scope_count=split['priority_split_scope_count'],native_years=split['split_natives'],keys=split['split_keys'],samples=split['split_samples'],no_automatic_restart=True),dict(id='TECH-27-30-OLD28',subtodo='02-06/其他证券年份与桶',state='EXISTING_BINDING_QUEUE_FIRST_NATIVE_REUSE_REQUIRED',owner=str(G/'technical_27_30_single_lane_v1'),scope_count=split['old_scope_count'],keys=split['old_keys'],samples=split['old_samples'],exclude_ns2_newyears=True,no_automatic_restart=True)]
 for q in queues:packages.append(dict(id=q['owner']+':lane_'+str(q['lane']),subtodo='02-06/全部历史范围产出与暂停中断',state='FAILED_QUEUE_RECONCILE_BEFORE_ANY_NEW_SCOPE',owner=q['owner'],lane=q['lane'],failure_scopes=[f['scope']for f in q['failures']],next_unit='one existing original native-year request with exact targetSHA/profile; preserve full seed and history',shared_reference_input='read-only reuse; not a new raw preparation',duplicate_policy='CHECK/COMMIT/native evidence reconciled before selecting next native-year',auto_restart=False))
 write('WORK_PACKAGES.json',dict(status='DISJOINT_OWNER_PROPOSALS_NOT_EXECUTION_RELEASE',packages=packages,not_a_complete_all_history_coverage=True,need_root=['v3 source-boundary inherited branch','actual scope index vs master adoption','real pilot and independent cold0','resource allocation for independent native-year','orphan/failed queue member reconciliation before selecting unattempted work'],factor_calls=0,formal_credit=0))
 write('READINESS.json',dict(at=datetime.datetime.now(datetime.timezone.utc).isoformat(),status='SOURCE_CLOSURE_AND_PILOT_FRONTDOOR_REVERIFIED_WAIT_ROOT_NOT_MEMORY_PASS',release=api.pin(R/'RELEASE.json'),pins_verified=len(release['pins']),scope_index=api.pin(R/'SCOPE_INDEX.json'),inspection=api.pin(R/'CANONICAL_INSPECTION.json'),pilot_scope=row,proof=proof,shared_annual_bytes=budget,shared_annual_cap=256<<20,old_compute_launch=rec['old_compute_launch'],old_compute_exit=rec['old_compute_exit'],old_compute_identity_now=old_identity_now,live_technical=live,locks=locks,queue_owners=queues,root_adoption_exists=(R/'ROOT_RECOVERY_ADOPTION.json').exists(),root_selection_exists=(R/'ROOT_SELECTION.json').exists(),native_launches=0,formula_calls=0,formal_credit=0))
 write('RUN_INSTRUCTIONS.json',dict(existing_entry=str(R/'run.py'),argv=[str(G.parents[1]/'.venv-qlib/bin/python'),'-B',str(R/'run.py'),'pilot'],root_schema_source=api.pin(R/'README.md'),requires_actual_root_adoption_and_selection=True,allocation='ROOT unique scheduler; no launch by this audit',original_cap=1<<30,threads=2,expected_pilot_keys=428,after_pilot='native compute0 and gone then original independent storage0; WAIT_ROOT; not full265 annual pass'))
 print('424_PINS_PILOT_METADATA_OWNER_LOCKS_REVERIFIED_NO_LAUNCH')
if __name__=='__main__':main()
