"""Full bucket-year evidence only; no producer/checker or qualification recomputation."""
from pathlib import Path
from collections import Counter
import json,hashlib
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent;BASE=GOAL.parent;PIPE=BASE/'本地自动流水线_2026-12-03';FULL=GOAL/'technical_full_history_scope_v1';TOTAL=3243359220;CACHE={}
def need(ok,reason):
 if not ok:raise ValueError(reason)
def digest(x):return hashlib.sha256(json.dumps(x,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False).encode()).hexdigest()
def pin(p):
 h=hashlib.sha256();size=0
 with p.open('rb') as f:
  for raw in iter(lambda:f.read(2<<20),b''):h.update(raw);size+=len(raw)
 return dict(path=str(p),bytes=size,sha256=h.hexdigest())
def checked(ref):
 p=Path(ref['path']);need(p.is_absolute() and ((p.resolve()==p and p.is_relative_to(BASE)) or p==BASE.parent/'.venv-qlib/bin/python') and 'dependency_windows' not in p.name,'CANONICAL_PERMITTED_ARTIFACT:'+str(p))
 stat=p.stat();signature=(stat.st_dev,stat.st_ino,stat.st_size,stat.st_mtime_ns)
 old=CACHE.get(str(p))
 if old is None or old[1]!=signature:CACHE[str(p)]=(pin(p),signature)
 need(CACHE[str(p)][0]==ref,'IMMUTABLE_ARTIFACT_DRIFT:'+str(p));return p
def doc(ref):return json.loads(checked(ref).read_bytes())
def check_release(path):
 for ref in json.loads(path.read_bytes())['pins']:checked(ref)

def metadata(year):
 need(year in ['2011','2012'],'ONLY_REVIEWED_2011_2012_COLLECTION')
 meta=GOAL/'technical2011_bucket44_v1' if year=='2011' else GOAL/'technical_bucket44_remaining_years_v1'/year
 target=json.loads((meta/'TARGETS.json').read_bytes());scope=json.loads((meta/'SCOPE_READY.json').read_bytes());pre=json.loads((meta/'PRESPECIFIED_READY.json').read_bytes());expected=json.loads((meta/'EXPECTED_READY.json').read_bytes())
 full=json.loads((FULL/'BUCKET_YEAR_SCOPE.json').read_bytes());need(full['keys']==TOTAL and full['partitions']==len(full['rows'])==1024,'EXACT_FULL_HISTORY_DENOMINATOR')
 need(sum(r['keys'] for r in full['rows'])==TOTAL and {r['scope_id'] for r in full['rows']}=={f'tech265.{b:02d}.{y}' for y in range(2010,2026) for b in range(64)},'DISJOINT1024_FULL_HISTORY_AXIS')
 row,=[r for r in full['rows'] if r['scope_id']==f'tech265.44.{year}'];year_scope=doc(row['year_scope']);jobs={r['native']:r for r in year_scope['jobs'] if r['native']%64==44}
 need(target['year']==scope['year']==pre['year']==expected['year']==year and target['bucket']==scope['bucket']==pre['bucket']==expected['bucket']==44,'EXACT_YEAR_BUCKET')
 need(target['component_keys']==scope['component_keys']==pre['component_keys']==expected['component_keys']==row['keys'] and scope['components']==316 and scope['definitions']==265,'EXACT_FULL_BUCKETYEAR_KEYS')
 need(scope['targets']==pin(meta/'TARGETS.json') and scope['prespecified']==expected['prespecified']==pin(meta/'PRESPECIFIED_READY.json'),'FROZEN_SCOPE_TARGET_EXPECTATION_BINDING')
 need(target['target_sha256']==pre['target_sha256']==expected['target_sha256']==digest(target['targets']),'EXACT_TARGET_SHA')
 need(pre['targets']==pin(meta/'TARGETS.json') and set(map(int,target['targets']))==set(jobs) and len(jobs)==row['native_years'],'EXACT_QUALIFIED_NATIVE_PROJECTION')
 for sid,days in target['targets'].items():
  need(days==sorted(set(days)) and all(d.startswith(year+'-') for d in days),'EXACT_TARGET_DATES')
  need(jobs[int(sid)]['observations']==len(days) and jobs[int(sid)]['component_keys']==316*len(days) and jobs[int(sid)]['observation_dates_sha256']==digest(days),'FULLSCOPE_NATIVE_DATE_SHA')
 need(len(pre['catalog_components'])==len(set(map(tuple,pre['catalog_components'])))==316 and len({r[0] for r in pre['catalog_components']})==265,'EXACT_265_316_COMPONENT_CATALOG')
 wanted=expected['expected_rows']+expected['stc_expected_rows'];need(len(wanted)==len({tuple(r['key']) for r in wanted})==pre['sample_cases'],'DYNAMIC_PRESPECIFIED_SAMPLE_AXIS')
 sample_keys={(sample['day'],f"SHARADAR:{sample['native']}",sid,component) for sample in pre['samples'] for sid,component in pre['catalog_components'] if sid in sample['source_ids']}
 need(len(pre['samples'])==pre['sample_coordinates'] and {tuple(r['key']) for r in wanted}==sample_keys,'EXACT_FROZEN_SAMPLE_COORDINATES')
 for r in wanted:need(r['key'][1].startswith('SHARADAR:') and r['key'][0] in target['targets'][r['key'][1].split(':')[1]],'SAMPLE_WITHIN_TARGET_SCOPE')
 need(expected['before_production'] is True and expected['all_keys_independent_arithmetic'] is False and expected['efficacy_authorized'] is False and expected['effects'] is False,'EXPECTED_BEFORE_PRODUCTION_ONLY')
 checked(expected['ordered_dependencies']);checked(expected['read_ledger']);check_release(meta/'PRODUCTION_RELEASE.json')
 complete,=[r for r in scope['input_controls'] if Path(r['path']).name=='INPUT_COMPLETE.json'];checked(complete)
 input_sha=digest([pin(meta/'SCOPE_READY.json'),pin(meta/'TARGETS.json'),pin(meta/'PRESPECIFIED_READY.json'),pin(meta/'EXPECTED_READY.json'),complete,*scope['parts']])
 return meta,target,scope,pre,expected,wanted,row,input_sha

def owners(year,target):
 if year=='2012':
  meta=GOAL/'technical_bucket44_remaining_years_v1/2012';queue=json.loads((meta/'QUEUE.json').read_bytes());need({r['native'] for r in queue['jobs']}==set(map(int,target['targets'])),'EXACT_YEAR_QUEUE');return {int(n):meta for n in target['targets']},[(meta,'YEAR_NATIVE_EXPECTED_PRODUCED_CHECKED_NOT_POSTED')]
 mapping={122988:GOAL/'technical2011_bucket44_native_v2'};terminals=[]
 for lane in [1,2]:
  root=GOAL/f'technical2011_bucket44_queue_{lane}_v1';check_release(root/'RELEASE.json');q=json.loads((root/'QUEUE.json').read_bytes())
  for job in q['jobs']:need(job['native'] not in mapping,'DISJOINT_2011_NATIVE_OWNERS');mapping[job['native']]=root
  terminals.append((root,'OWNED_2011_NATIVE_QUEUE_COMPUTED_CHECKED_NOT_POSTED'))
 need(set(mapping)==set(map(int,target['targets'])),'EXACT_ALL2011_NATIVE_OWNERS');return mapping,terminals

def phase(root,task,kind):
 folder=root/'native'/task;exit=json.loads((folder/(kind+'.exit.json')).read_bytes());launch=json.loads((folder/(kind+'.launch.json')).read_bytes())
 need(type(exit['native_exit']) is int and exit['native_exit']==0 and exit['reason'] is None and exit['source']=='OWN_SUBPROCESS_WAIT','ACTUAL_NATIVE_WAIT_ZERO')
 need(launch['pid']==exit['pid'] and launch['identity']==exit['identity'] and launch['argv'][-2:]==[kind,task] and Path(launch['argv'][-3])==root/'recover.py','EXACT_NATIVE_PID_START_ARGV')
 need(launch['rss_cap']==1<<30 and exit['peak_sampled_rss']<=launch['rss_cap'],'ACTUAL1GIB_BUDGET')
 return dict(launch=pin(folder/(kind+'.launch.json')),exit=pin(folder/(kind+'.exit.json')),pid=exit['pid'])

def validate_counts(counts,keys,samples):
 need(counts['structure']==dict(mode='full',checked=keys,expected=keys,differences=0),'FULL_NATIVE_STRUCTURE_REQUIRED')
 need(counts['numeric']==dict(mode='prespecified_sample',checked=samples,expected=samples,differences=0),'EXACT_DYNAMIC_SAMPLE_SUBSET')

def verify_native(meta,target,scope,expected,wanted,input_sha,native,root):
 year=target['year']
 days=target['targets'][str(native)];required=sum(r['key'][1]==f'SHARADAR:{native}' and r['key'][0] in days for r in wanted);receipt_path=meta/f'CHECK_{native}.json';receipt=json.loads(receipt_path.read_bytes());need(receipt['status']==f'{year}_SINGLE_NATIVE_STRUCTURE_AND_FROZEN_SAMPLES_PASSED' and receipt['native']==native and receipt['expected']==pin(meta/'EXPECTED_READY.json'),'EXACT_NATIVE_CHECK_RECEIPT')
 validate_counts(receipt['counts'],316*len(days),required);need(receipt['all_keys_independent_arithmetic'] is False and receipt['full_history_complete'] is False and receipt['efficacy_authorized'] is False and receipt['effects'] is False,'SCOPED_CHECK_BOUNDARY')
 checked(receipt['checker_source']);check_phase=phase(root,str(native),'check');need(json.loads((root/'native'/str(native)/'check.log').read_bytes())==receipt,'REAL_CHECK_STDOUT_RECEIPT')
 segment_paths=sorted((root/'segments').glob(f'{native}_segment*.json'));need(segment_paths,'ACTUAL_COMPUTE_SEGMENTS');compute=[];last=None
 for i,path in enumerate(segment_paths,1):
  task=f'{native}_segment{i:03d}';need(path.name==task+'.json','CONTIGUOUS_COMPUTE_SEGMENTS');actual=phase(root,task,'compute');result=json.loads(path.read_bytes());need(result['pid']==actual['pid'] and result['native']==native and result['effects'] is False,'COMPUTE_PID_RESULT_BINDING');need(result['result']['published']<=12,'BOUNDED12_NEW_BLOCKS');last=result['result'];compute.append(actual|dict(result=pin(path)))
 need(last['complete'] is True and last['keys']==316*len(days) and last['ready']==receipt['ready'],'ACTUAL_FINAL_NATIVE_RESULT_READY')
 out=meta/'runs'/str(native);need(Path(receipt['ready']['path'])==out/'READY.json','OWNED_NATIVE_OUTPUT');ready=doc(receipt['ready']);binding=dict(chunk_days=4,format='NATIVE_SHARED_COMPACT_V1',input=input_sha,mode='prepared_real',schedule=digest({str(native):days}),scope=[native])
 need(json.loads((out/'SCOPE.json').read_bytes())==ready['binding']==binding and ready['keys']==316*len(days) and len(ready['natives'])==1 and ready['effects'] is False,'EXPLICIT_NATIVE_BINDING_PROJECTION')
 frame=out/str(native)/'source_frame';boundary=json.loads((frame/'BOUNDARY.json').read_bytes());frame_manifest=json.loads((frame/'window_manifest.json').read_bytes());frame_data=pin(frame/'window.parquet')
 need(frame_manifest['binding']==binding|dict(native=native,end=days[-1]) and {k:frame_data[k] for k in ['bytes','sha256']}==frame_manifest['parquet'],'PERSISTED_NATIVE_FRAME_BINDING_HASH')
 b=boundary['boundary'];complete,=[r for r in scope['input_controls'] if Path(r['path']).name=='INPUT_COMPLETE.json'];need(b['native_id']==native and b['qualification_target_sha256']==binding['schedule'] and b['verified_frame_set_sha256']==digest(boundary['windows']) and b['input_complete_sha256']==complete['sha256'] and b['native_index_sha256']==scope['native_index']['sha256'],'EXACT_NATIVE_SOURCE_BOUNDARY')
 for artifact in [frame/'BOUNDARY.json',frame/'window_manifest.json',frame/'window.parquet']:checked(pin(artifact))
 nr=doc(ready['natives'][0]);need(Path(ready['natives'][0]['path'])==out/str(native)/'READY.json' and nr['binding']==binding and nr['keys']==ready['keys'],'NATIVE_READY_EXACT_PATH')
 order=list(reversed(range(0,len(days),4)));need(len(nr['blocks'])==len(order),'COMPLETE_NATIVE_BLOCK_COUNT');native_states=Counter();coordinate=None
 for offset,ref in zip(order,nr['blocks'],strict=True):
  block=doc(ref);folder=out/str(native)/f'block_{offset:03d}';slots=days[offset:offset+4]
  need(Path(ref['path'])==folder/'COMMIT.json' and block['native']==native and block['binding']==binding and block['dates']==slots and block['keys']==316*len(slots),'ALL316_GRID_BLOCK_SCOPE')
  need(Path(block['window']['path'])==out/str(native)/'coordinate_window.parquet','EXACT_WINDOW_PATH');checked(block['window'])
  if coordinate is None:coordinate=block['window']
  else:need(coordinate==block['window'],'ONE_NATIVE_WINDOW_PIN')
  need(block['tables'] and block['canonical'],'CANONICAL_OUTPUT_CERTIFICATE')
  for table in block['tables'].values():need(checked(table).parent==folder,'OWNED_BLOCK_TABLE')
  native_states.update(block['states'])
 need(dict(native_states)==nr['states']==ready['states'] and sum(native_states.values())==ready['keys'],'COMPLETE_NATIVE_STATE_CENSUS')
 return dict(native=native,keys=ready['keys'],samples=required,receipt=pin(receipt_path),check_phase=check_phase,compute_phases=compute,ready=receipt['ready'],native_ready=ready['natives'][0],scope=pin(out/'SCOPE.json'),coordinate=coordinate),native_states

def collect_year(year):
 meta,target,scope,pre,expected,wanted,fullrow,input_sha=metadata(year);mapping,terminals=owners(year,target);missing=[]
 for root,status in terminals:
  p=root/'TERMINAL.json'
  if not p.is_file():missing.append(str(p));continue
  terminal=json.loads(p.read_bytes());owned=[n for n,r in mapping.items() if r==root];need(terminal['natives']==len(owned) and terminal['keys']==sum(316*len(target['targets'][str(n)]) for n in owned),'COMPLETE_QUEUE_TERMINAL_COUNTS')
  need(terminal['status']==status and terminal['efficacy_authorized'] is False and terminal['effects'] is False,'ORIGINAL_QUEUE_TERMINAL')
 for n,root in mapping.items():
  for p in [meta/f'CHECK_{n}.json',root/'native'/str(n)/'check.exit.json',meta/'runs'/str(n)/'READY.json']:
   if not p.is_file():missing.append(str(p))
 if missing:
  failures=[]
  for native,root in mapping.items():
   for task in (root/'native').glob(str(native)+'*'):
    if task.name.split('_')[0]!=str(native):continue
    for path in task.glob('*.exit.json'):
     e=json.loads(path.read_bytes())
     if e.get('native_exit')!=0 or e.get('reason') is not None:failures.append(dict(path=str(path),native_exit=e.get('native_exit'),reason=e.get('reason')))
  return None,dict(scope_id=f'tech265.44.{year}',status='FAILED_SCOPE_NOT_ACCEPTED' if failures else 'WAITING_FULL_BUCKETYEAR_INCOMPLETE',missing=missing,failures=failures)
 if year=='2012':phase(meta,'scope','expected')
 records=[];states=Counter();samples=0
 for native,root in sorted(mapping.items()):
  record,native_states=verify_native(meta,target,scope,expected,wanted,input_sha,native,root)
  records.append(record);states.update(native_states);samples+=record['samples']
 keys=sum(r['keys'] for r in records);need(keys==fullrow['keys']==target['component_keys'] and samples==pre['sample_cases']==len(wanted) and sum(states.values())==keys,'FULL_BUCKETYEAR_TOTALS')
 result=dict(status='COMPLETE_TECH265_BUCKETYEAR_STRUCTURE_AND_PRESPECIFIED_SAMPLES_VERIFIED',scope_id=f'tech265.44.{year}',year=year,bucket=44,natives=len(records),keys=keys,prespecified_cases=samples,finite_arithmetic_cases=sum(r['state']=='FINITE' for r in wanted),states=dict(states),records=records,targets=pin(meta/'TARGETS.json'),expected=pin(meta/'EXPECTED_READY.json'),prespecified=pin(meta/'PRESPECIFIED_READY.json'),ordered_dependencies=expected['ordered_dependencies'],scope=pin(meta/'SCOPE_READY.json'),full_scope_partition=fullrow,full_scope_manifest=pin(FULL/'BUCKET_YEAR_SCOPE.json'),verified_artifact_pins=[v[0] for _,v in sorted(CACHE.items())],all_keys_independent_arithmetic=False,accepted_usable_factor_definitions=0,full_history_complete=False,efficacy_authorized=False,effects=False)
 p=HERE/'accepted'/(result['scope_id']+'.json');p.parent.mkdir(exist_ok=True)
 if p.exists():need(json.loads(p.read_bytes())==result,'PREVIOUS_ROOT_EVIDENCE_DRIFT')
 else:
  with p.open('x') as f:json.dump(result,f,ensure_ascii=False,indent=2)
 return dict(scope_id=result['scope_id'],year=year,bucket=44,keys=keys,natives=len(records),prespecified_cases=samples,finite_arithmetic_cases=result['finite_arithmetic_cases'],states=dict(states),full_scope_partition_sha256=digest(fullrow),evidence=pin(p)),None

def collect():
 CACHE.clear();records=[];waiting=[];errors=[]
 release=HERE/'RELEASE.json'
 if release.exists():check_release(release)
 for year in ['2011','2012']:
  try:
   record,status=collect_year(year)
   if record:records.append(record)
   else:waiting.append(status)
  except (ValueError,KeyError,OSError,TypeError,AssertionError) as error:errors.append(dict(scope_id=f'tech265.44.{year}',status='EVIDENCE_REJECTED_NOT_COUNTED',reason=repr(error)))
 return dict(status='ONLY_COMPLETE_BUCKETYEAR_COLLECTION_NOT_POSTED',verified=records,waiting=waiting,errors=errors,supported_years=['2011','2012'],unsupported_2010_reason='Needs separate exact mapping and adoption of old122988 capacity; not guessed',official_write=False)
if __name__=='__main__':
 result=collect();(HERE/'COLLECTED.json').write_text(json.dumps(result,ensure_ascii=False,indent=2));print(json.dumps(dict(verified=len(result['verified']),waiting=len(result['waiting']),errors=result['errors'],official_write=False)))
