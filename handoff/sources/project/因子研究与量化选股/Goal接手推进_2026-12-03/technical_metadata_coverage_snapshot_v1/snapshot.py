"""One bounded owner-based metadata snapshot; no payload reads/formula/ledger writes."""
from pathlib import Path
from collections import defaultdict
from hashlib import sha256
from datetime import datetime,timezone
import json,sys,os
HERE=Path(__file__).resolve().parent;G=HERE.parent;BASE=G.parent;PIPE=BASE/'本地自动流水线_2026-12-03';PROFILE='PRICE265_NATIVE_HISTORY_ASOF_XNAS_DAILY_V1_CANDIDATE'
START=datetime.now(timezone.utc).isoformat();META={};UNRESOLVED=[];RECORDS=[];SOURCES=[];TABLES={};CURRENT=None;DUPLICATES=[];UNSTARTED=[]
def deny(event,args):
 if event=='open'and isinstance(args[0],(str,bytes,os.PathLike))and Path(os.fsdecode(args[0])).suffix in['.parquet','.npy','.npz']:raise PermissionError('SNAPSHOT_METADATA_ONLY_NO_PAYLOAD')
sys.addaudithook(deny)
def read(path):
 p=Path(path).resolve();a=p.stat();raw=p.read_bytes();z=p.stat()
 if(a.st_size,a.st_mtime_ns)!=(z.st_size,z.st_mtime_ns):raise ValueError('CHANGED_DURING_READ')
 ref=dict(path=str(p),bytes=len(raw),sha256=sha256(raw).hexdigest());META[str(p)]=ref
 if CURRENT is not None:CURRENT.add(str(p))
 return json.loads(raw)
def verify(ref):
 obj=read(ref['path']);assert META[str(Path(ref['path']).resolve())]==ref;return obj
def digest(x):return sha256(json.dumps(x,sort_keys=True,separators=(',',':'),ensure_ascii=False,allow_nan=False).encode()).hexdigest()
def phase(owner,task,kind):
 root=Path(owner)/'native'/task;a=read(root/(kind+'.launch.json'));e=read(root/(kind+'.exit.json'));assert a['pid']==e['pid']and a['identity']==e['identity']and a['identity']is not None;assert e['source']=='OWN_SUBPROCESS_WAIT'and e['native_exit']==0 and e['reason']is None
 assert a['argv'][-2:]==[kind,task]and Path(a['argv'][-3])==Path(owner)/'recover.py';return dict(pid=e['pid'],launch=META[str((root/(kind+'.launch.json')).resolve())],exit=META[str((root/(kind+'.exit.json')).resolve())])
def source(group,year,meta,owner_map=None,targets=None,mapped=None):
 SOURCES.append(dict(group=group,year=year,meta=str(meta),owner_map={str(k):str(v)for k,v in(owner_map or{}).items()},targets=targets,mapped=mapped))
# Source44/2010 is explicitly mapped, including retained complete122988.
p=read(G/'technical44_preparation/PLAN.json')
for sid,s in p['source_map'].items():source('mapped44_2010','2010',G/'technical44_preparation',owner_map={int(sid):G/'technical44_native_run_v1'},targets={sid:s['dates']},mapped=s)
# Source2011 ownership from exact two QUEUEs and dedicated original122988 worker.
meta=G/'technical2011_bucket44_v1';owners={122988:G/'technical2011_bucket44_native_v2'}
for i in[1,2]:
 own=G/f'technical2011_bucket44_queue_{i}_v1'
 for row in read(own/'QUEUE.json')['jobs']:assert row['native']not in owners;owners[row['native']]=own
source('bucket44_2011','2011',meta,owners)
# Remaining44 years: original recover writes into its own year/runs.
for year in range(2012,2026):
 meta=G/'technical_bucket44_remaining_years_v1'/str(year)
 if(meta/'TARGETS.json').exists():source('bucket44_remaining',str(year),meta)
# Enumerate only original frozen plans and stat each named runs directory.
for group,plan in [('generic960',G/'technical_generic_scope_execution_v2/PLAN.json'),('bucket08',G/'technical_bucket08_scope_binding_v1/PLAN.json'),('old27_30',G/'technical_bucket27_30_oldyear_execution_v1/PLAN.json')]:
 data=read(plan)
 for item in data['scopes']:
  meta=Path(item['write_path'])
  if(meta/'runs').exists():source(group,item['year'],meta)
# Split original ownership is v3; namespace2 failure predecessors have no factor
# blocks and are not promoted as owners. We do not scan their source frame payloads.
for b in[27,30]:
 for year in['2024','2025']:
  for ns in['ns1','ns2']:
   meta=G/'technical_ns2_production_candidate_v3/scopes'/f'bucket_{b}'/year/ns
   if(meta/'runs').exists():source('split27_30_'+ns,year,meta)
seen_output=set()
for item in SOURCES:
 meta=Path(item['meta']);mapped=item['mapped'];target=item['targets']or read(meta/'TARGETS.json')['targets']
 if mapped:
  outputs=[(mapped['native'],Path(mapped['output_root']))]
 else:outputs=[(int(p.name),p)for p in(meta/'runs').iterdir()if p.is_dir()and p.name.isdigit()]if(meta/'runs').exists()else[]
 for native,out in outputs:
  if not out.exists():UNSTARTED.append(dict(group=item['group'],year=item['year'],native=native,output=str(out),status='MAPPED_NOT_STARTED_AT_OBSERVATION'));continue
  if str(out.resolve())in seen_output:DUPLICATES.append(dict(output=str(out),source=item['group'],reason='same physical output owner already inventoried'));continue
  seen_output.add(str(out.resolve()));CURRENT=set();row=dict(group=item['group'],year=item['year'],native=native,namespace=2 if item['group'].endswith('_ns2')else 1,numeric_profile=PROFILE,meta=str(meta),output=str(out),committed_keys=0,table_bytes=0,complete_checked=False,checked_keys=0,unchecked_commit_keys=0,blocks=0,issues=[])
  try:
   assert str(native)in target;days=target[str(native)];row['target_keys']=316*len(days);row['target_sha256']=digest({str(native):days});folder=out/str(native);commits=[];unique_dates=set()
   binding=read(out/'SCOPE.json');assert binding['schedule']==row['target_sha256']and binding['scope']==[native]
   for block in sorted(folder.glob('block_*')):
    if not(block/'COMMIT.json').exists():continue
    cm=read(block/'COMMIT.json');assert cm['binding']==binding and cm['native']==native and cm['keys']==316*len(cm['dates']);assert not(unique_dates&set(cm['dates']));unique_dates.update(cm['dates']);assert set(cm['dates'])<=set(days)
    for kind,ref in cm['tables'].items():
     path=Path(ref['path']);assert path==block/(kind+'.parquet');assert path.stat().st_size==ref['bytes'];key=str(path.resolve())
     if key in TABLES:assert TABLES[key]==ref
     else:TABLES[key]=ref
     row['table_bytes']+=ref['bytes']
    row['committed_keys']+=cm['keys'];row['blocks']+=1;commits.append(META[str((block/'COMMIT.json').resolve())])
   full=False
   if(out/'READY.json').exists():
    ready=read(out/'READY.json');nr=verify(ready['natives'][0]);assert ready['binding']==nr['binding']==binding and ready['keys']==nr['keys']==row['target_keys'];assert{r['path']for r in nr['blocks']}=={r['path']for r in commits};assert row['committed_keys']==row['target_keys']and unique_dates==set(days);full=True;row['ready']=META[str((out/'READY.json').resolve())]
   owner=Path(item['owner_map'].get(str(native),str(meta)));row['phase_owner']=str(owner)
   if mapped and native==122988:
    old=G/'tech265_51block_continuation_v2';term=read(old/'TERMINAL.json');e=read(old/'900105_check.exit.json');launch=read(old/'900105_check.launch.json');assert term['status']=='ANNUAL_NATIVE_CHECK_PASSED'and term['counts']['structure']==dict(mode='full',checked=79632,expected=79632,differences=0)and term['counts']['numeric']['differences']==0;assert e['native_exit']==e['supervisor_exit']==0 and e['reason']is None and e['pid']==e['adapter_pid'];assert launch['outputs']==[str(out)]and launch['phase']=='check';receipt=read(Path(term['receipt']));assert receipt['status']=='passed'and receipt['complete']is True and receipt['comparison']['passed']is True and receipt['observed']['counts']==term['counts'];assert any(r==row['ready']for r in receipt['observed']['pins']);assert full;row['checked_keys']=79632;row['complete_checked']=True;row['check_proof']=dict(owner=str(old),pid=e['pid'],terminal=META[str((old/'TERMINAL.json').resolve())]);row['phase_owner']=str(old)
   elif(meta/f'CHECK_{native}.json').exists():
    check=read(meta/f'CHECK_{native}.json');expect=verify(check['expected']);assert Path(check['expected']['path'])==meta/'EXPECTED_READY.json'and expect['target_sha256']==digest(target)and expect['before_production']is True;assert full and check['native']==native and check['ready']==row['ready'];assert check['counts']['structure']==dict(mode='full',checked=row['target_keys'],expected=row['target_keys'],differences=0);numeric=check['counts']['numeric'];wanted=sum(x['key'][1]==f'SHARADAR:{native}'and x['key'][0]in days for x in expect['expected_rows']+expect['stc_expected_rows']);assert numeric['checked']==numeric['expected']==wanted and numeric['differences']==0;cp=phase(owner,str(native),'check');assert read(owner/'native'/str(native)/'check.log')==check
    segment_paths=sorted((owner/'segments').glob(f'{native}_segment*.json'));assert segment_paths
    for i,path in enumerate(segment_paths,1):
     task=f'{native}_segment{i:03d}';assert path.name==task+'.json';sp=phase(owner,task,'compute');seg=read(path);assert seg['pid']==sp['pid']and seg['result']['published']<=12
    assert seg['result']['complete']is True and seg['result']['ready']==row['ready'];row['checked_keys']=row['target_keys'];row['complete_checked']=True;row['check_proof']=cp;row['samples']=numeric['checked']
   row['complete_READY']=full
  except Exception as error:row['issues'].append(repr(error));UNRESOLVED.append(dict(group=row['group'],year=row['year'],native=native,output=str(out),reason=repr(error)))
  row['unchecked_commit_keys']=row['committed_keys']-row['checked_keys'];row['metadata_bytes']=sum(META[p]['bytes']for p in CURRENT);row['metadata_files']=[META[p]for p in sorted(CURRENT)];CURRENT=None;RECORDS.append(row)
# Coverage dedup by declared full native target identity; identical physical owner
# already deduped. A conflicting same native/year/profile is unresolved, not added.
coverage={};dedup=[]
for row in RECORDS:
 identity=(row['namespace'],row['native'],row['year'],row['numeric_profile'],row.get('target_sha256'))
 if identity in coverage:
  dedup.append(dict(identity=list(identity),kept=coverage[identity]['output'],excluded=row['output']));continue
 coverage[identity]=row
summary={}
for row in coverage.values():
 key=row['group']+':'+row['year'];s=summary.setdefault(key,dict(group=row['group'],year=row['year'],native_outputs=0,complete_checked_natives=0,checked_keys=0,committed_keys=0,unchecked_commit_keys=0,table_bytes=0,metadata_bytes=0,unresolved_natives=0))
 for name in['checked_keys','committed_keys','unchecked_commit_keys','table_bytes','metadata_bytes']:s[name]+=row[name]
 s['native_outputs']+=1;s['complete_checked_natives']+=int(row['complete_checked']);s['unresolved_natives']+=bool(row['issues'])
# Authoritative denominator from existing1024 full-scope manifest, with split
# owner denominators read from their frozen TARGETS (not counted as full buckets).
full=read(G/'technical_full_history_scope_v1/BUCKET_YEAR_SCOPE.json');assert full['keys']==3243359220
planned=defaultdict(lambda:dict(target_keys=0,target_native_years=0,owner_scope_count=0))
for scope in full['rows']:
 b=scope['bucket'];year=str(scope['year'])
 if b==44:group='mapped44_2010'if year=='2010'else'bucket44_2011'if year=='2011'else'bucket44_remaining'
 elif b==8:group='bucket08'
 elif b in[27,30]:
  if year in['2024','2025']:continue
  group='old27_30'
 else:group='generic960'
 q=planned[group+':'+year];q['target_keys']+=scope['keys'];q['target_native_years']+=scope['native_years'];q['owner_scope_count']+=1
for b in[27,30]:
 for year in['2024','2025']:
  for ns in['ns1','ns2']:
   t=read(G/'technical_ns2_production_candidate_v3/scopes'/f'bucket_{b}'/year/ns/'TARGETS.json');q=planned['split27_30_'+ns+':'+year];q['target_keys']+=t['component_keys'];q['target_native_years']+=len(t['targets']);q['owner_scope_count']+=1
for key,denominator in planned.items():
 group,year=key.split(':');q=summary.setdefault(key,dict(group=group,year=year,native_outputs=0,complete_checked_natives=0,checked_keys=0,committed_keys=0,unchecked_commit_keys=0,table_bytes=0,metadata_bytes=0,unresolved_natives=0));q.update(denominator)
assert sum(x['target_keys']for x in summary.values())==3243359220
# Existing three-endpoint capacity wire test is a separate overlapping diagnostic;
# count physical stored tables but never add its948 keys to research coverage.
probe=PIPE/'technical_adapter/price_capacity_probe/real_2010_44_capacity_v1';diagnostic=[]
for i in range(3):
 cm=read(probe/'computed/122988'/f'block_{i:03d}/COMMIT.json');diagnostic.append(dict(commit=META[str((probe/'computed/122988'/f'block_{i:03d}/COMMIT.json').resolve())],keys=cm['keys'],table_bytes=sum(x['bytes']for x in cm['tables'].values()),coverage_credit=0))
 for ref in cm['tables'].values():
  p=Path(ref['path']);assert p.stat().st_size==ref['bytes'];TABLES.setdefault(str(p.resolve()),ref)
# Report complete native axes lacking a complete owner-level collector separately.
complete_scopes=[];collector_gaps=[]
for item in SOURCES:
 if item['mapped']:continue
 target=read(Path(item['meta'])/'TARGETS.json')['targets'];rows=[r for r in RECORDS if r['meta']==item['meta']]
 if len(rows)==len(target)and all(r['complete_checked']for r in rows):
  own=Path(item['meta']);collected=own/'COLLECTED.json';record=dict(group=item['group'],year=item['year'],owner=item['meta'],natives=len(rows),keys=sum(r['checked_keys']for r in rows),collected_exists=collected.exists())
  if collected.exists():read(collected);record['collected']=META[str(collected.resolve())]
  else:collector_gaps.append(record)
  complete_scopes.append(record)
result=dict(status='BOUNDED_METADATA_COVERAGE_STORAGE_SNAPSHOT_NOT_FORMAL_CREDIT',at=datetime.now(timezone.utc).isoformat(),observation_start=START,complete_owner_scopes=complete_scopes,complete_native_axes_missing_collector=collector_gaps,technical_full_denominator=3243359220,source_controls=[dict(group=x['group'],year=x['year'],meta=x['meta'],owner_map=x['owner_map'])for x in SOURCES],summary=list(summary.values()),totals=dict(complete_checked_natives=sum(x['complete_checked_natives']for x in summary.values()),checked_keys=sum(x['checked_keys']for x in summary.values()),committed_keys=sum(x['committed_keys']for x in summary.values()),unchecked_commit_keys=sum(x['unchecked_commit_keys']for x in summary.values()),research_table_bytes=sum(x['table_bytes']for x in summary.values()),unique_physical_table_bytes_including_diagnostic=sum(x['bytes']for x in TABLES.values()),metadata_bytes_read=sum(x['bytes']for x in META.values())),records=RECORDS,mapped_not_started=UNSTARTED,unresolved=UNRESOLVED,duplicate_physical_sources=DUPLICATES,duplicate_coverage_excluded=dedup,overlapping_3endpoint_diagnostic=diagnostic,metadata_pins=list(META.values()),payload_reads=0,formula_calls=0,formal_credit=0,atomic_across_live_queues=False)
with(HERE/'SNAPSHOT.json').open('x')as f:json.dump(result,f,ensure_ascii=False,indent=2)
print(json.dumps(dict(totals=result['totals'],unresolved=len(UNRESOLVED),records=len(RECORDS))))
