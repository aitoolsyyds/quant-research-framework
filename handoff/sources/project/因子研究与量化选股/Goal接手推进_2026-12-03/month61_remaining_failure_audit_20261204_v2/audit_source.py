import pathlib,json,sys,importlib.util,fcntl,hashlib,subprocess,time
G=pathlib.Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/Goal接手推进_2026-12-03'); BASE=G.parent;sys.path.insert(0,str(G/'month61_gc_posting_v2'));sys.path.insert(0,str(BASE/'本地自动流水线_2026-12-03/scheduler_v2'))
from processes import process_identity
def doc(p):return json.loads(p.read_text())
s=importlib.util.spec_from_file_location('_auditpost',G/'month61_gc_posting_v2/post.py');P=importlib.util.module_from_spec(s);s.loader.exec_module(P)
raw=P.v.shared.snapshot(P.v.shared.CTL)['raw'][P.v.L.EVENTS];posted={s for line in raw.splitlines() for s in json.loads(line).get('slots',[])}
rows=[]
for p in sorted((G/'month61_gc_execution_v1/native_runs').glob('*/TERMINAL_FAILED.json')):
 sid=p.parent.name
 if sid in posted:continue
 out=G/'month61_remaining_native/runs'/sid; plan=doc(out/'plan.json'); cs=sorted((out/'baseline').glob('*/commit.json')); ex=[]
 for q in sorted((G/'month61_remaining_native/native_state/attempts'/sid).glob('compute-*/exit.json')):
  e=doc(q); ex.append(dict(path=str(q),sha256=hashlib.sha256(q.read_bytes()).hexdigest(),native_exit=e['native_exit'],reason=e.get('reason'),wall_seconds=e['wall_seconds'],peak=e.get('peak_group_rss_sampled'),adapter_old_identity_live=process_identity(e['pid'])==(e['supervisor_pgid'],e['adapter_start_identity']),supervisor_old_identity_live=process_identity(e['supervisor_pid'])==(e['supervisor_pgid'],e['supervisor_start_identity'])))
 lease=G/'month61_gc_execution_v1/scope_leases'/(sid+'.lock');free=None
 if lease.exists():
  with lease.open('r')as f:
   try:fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB);free=True;fcntl.flock(f,fcntl.LOCK_UN)
   except BlockingIOError:free=False
 rows.append(dict(scope=sid,retained_parts=len(cs),retained_keys=sum(doc(c)['keys']for c in cs),total_parts=sum(len(v['microbatches'])for v in plan['phase_keys'].values()),exact_scope=plan['exact_scope'],compute_exits=ex,compute_charged=sum(e['wall_seconds']for e in ex),compute_remaining=3600-sum(e['wall_seconds']for e in ex),original_scope_lease_free=free))
blocked=set();terminal_buckets=[]
for p in (G/'month61_fresh571_parallel_v1/lane_results').glob('*.json'):
 for r in doc(p):
  if r['status']!='BUCKET_RESOURCE_STOP_PRESERVED_OTHER_BUCKETS_INDEPENDENT':continue
  b=r['bucket']; done=set(r.get('completed',[])+r.get('failed',[])); terminal_buckets.append(b)
  for y in range(2010,2026):
   sid=f'month61.{b:02d}.{y}'
   if sid not in done and sid not in posted:blocked.add(sid)
pressure=int(subprocess.check_output(['sysctl','-n','kern.memorystatus_vm_pressure_level']))
result=dict(status='READ_ONLY_AUDIT_NO_PRODUCTION',pressure=pressure,official_events_sha256=hashlib.sha256(raw).hexdigest(),failed_unposted=rows,resource_bucket_deferred_unattempted=sorted(blocked),deferred_count=len(blocked),recommended_scope='month61.31.2014',recommendation='five original commits reusable; exact source/hash and A/B projections still require isolated preparation; pressure2 prohibits launch',production_started=False)
H=G/'month61_remaining_failure_audit_20261204_v2';H.mkdir(exist_ok=False);(H/'AUDIT.json').write_text(json.dumps(result,ensure_ascii=False,indent=2));print(json.dumps(dict(path=str(H/'AUDIT.json'),pressure=pressure,failed=len(rows),deferred=len(blocked),lease_busy=[r['scope']for r in rows if r['original_scope_lease_free']is False],old_live=[r['scope']for r in rows if any(e['adapter_old_identity_live']or e['supervisor_old_identity_live']for e in r['compute_exits'])],recommended=next(r for r in rows if r['scope']=='month61.31.2014')),ensure_ascii=False))
