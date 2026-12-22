"""Explicit firstblock input gate/compute, no action on import."""
from pathlib import Path
import ast,fcntl,gc,hashlib,importlib.util,json,os,shutil,sys,uuid
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent;OLD=GOAL/'technical_ns2_production_candidate_v3/scopes/bucket_27/2024/ns1';NATIVE=109467;TASK='tech265.27.2024.109467.firstblock.observation'
def need(ok,why):
 if not ok:raise ValueError(why)
def doc(p):return json.loads(Path(p).read_bytes())
def pin(p):
 p=Path(p);need(p.is_absolute() and not p.is_symlink(),'CANONICAL_MEMBER');b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def checked(ref):need(pin(ref['path'])==ref,'PIN_DRIFT');return Path(ref['path'])
def save(path,value):
 with Path(path).open('x')as f:json.dump(value,f,ensure_ascii=False,indent=2);f.write('\n')
 return pin(path)
def load(path,name):
 sp=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(sp);sys.modules[name]=m;sp.loader.exec_module(m);return m
def preflight():
 plan=doc(HERE/'PLAN.json')
 for ref in doc(HERE/'CODE_RELEASE.json')['pins']+plan['source_pins']:checked(ref)
 need(plan['native']==NATIVE and plan['rss_cap']==1<<30 and plan['threads']==2 and plan['gc_enabled'] is False,'EXACT_OBSERVATION_PLAN')
 return plan
def runtime(kind):
 probe=doc(HERE/'INTERPRETER_PROBE.json');launch=doc(HERE/'native'/TASK/(kind+'.launch.json'))
 need(launch['argv']==[probe['launch_python'],'-B','-u',str(HERE/'recover.py'),kind,TASK],'EXACT_LAUNCH_ARGV')
 need(sys.executable==probe['sys_executable'] and sys.orig_argv==[probe['runtime_python'],'-B','-u',str(HERE/'recover.py'),kind,TASK],'EXACT_RUNTIME_ARGV_SEPARATELY_BOUND')
 need(os.getpid()==launch['pid'] and launch['rss_cap']==1<<30,'ACTUAL_PHASE_PID')
 return launch

def gate(plan):
 sys.path.insert(0,str(GOAL.parent/'本地自动流水线_2026-12-03/scheduler_v2'));from processes import process_identity
 for path in [OLD/'native/109467_segment001/compute.launch.json',GOAL/'technical_27_30_single_lane_v1/attempts/1796346260584790000_24692/actions/27_2024_native_109467/native.launch.json']:
  launch=doc(path);need(process_identity(launch['pid'])!=tuple(launch['identity']),'FAILED_OLD_OWNER_STILL_ACTIVE')
 source=GOAL/'technical_27_2024_memory_candidate_v1';reuse=doc(source/'REUSE_PLAN.json');need(reuse['old_commits']==0 and reuse['old_factor_keys']==0,'EXPLICIT_ZERO_BASELINE')
 tool=load(GOAL/'technical_ns2_v2_input_reuse_tool_v1/reuse.py','_firstblock_existing_reuse_helpers')
 req=doc(checked(reuse['request']));target=doc(OLD/'TARGETS.json')['targets'][str(NATIVE)]
 binding=dict(schedule=req['target_sha256'],input=req['input_manifest_sha256'],mode='prepared_real',format='NATIVE_SHARED_COMPACT_V1',chunk_days=4,scope=[NATIVE])
 need(doc(OLD/'runs/109467/SCOPE.json')==binding and req['chunk_days']==req['endpoint_block']==4,'ORIGINAL_REQUEST_SCOPE_GEOMETRY')
 for ref in doc(OLD/'PRODUCTION_RELEASE.json')['pins']:tool.checked(ref)
 native=OLD/'runs/109467/109467';need(not any(native.glob('block_*')) and not(native/'READY.json').exists(),'OLD_ZERO_COMMITS_STILL_TRUE')
 for item in reuse['reuse']:tool.checked(item['source'])
 readset=doc(checked(req['component_catalog']));checkpoint=tool.load(tool.checked(readset['upstream_code']['checkpoint']),'_firstblock_original_c94')
 full=binding|dict(native=NATIVE,end=target[-1]);values,manifest=checkpoint.load(native/'source_frame',full)
 rows=values[NATIVE];need(set(values)=={NATIVE} and len(rows)==6794,'EXACT_CHECKPOINT_6794')
 need(all(r['native_security_id']==NATIVE and r['source_namespace_id']==1 and r['published_at'] is r['available_at'] is None for r in rows),'ORIGINAL_NAMESPACE_ACTUAL_NULL')
 boundary=doc(native/'source_frame/BOUNDARY.json');b=boundary['boundary'];index=doc(checked(req['native_index']));windows=[w for w in index['observations'][str(NATIVE)]['windows'] if w['day_start']<=target[-1]]
 need(boundary['windows']==windows and b['native_id']==NATIVE and b['namespace']==1 and b['coverage_end']==target[-1] and b['qualification_target_sha256']==req['target_sha256'] and b['input_complete_sha256']==req['input_complete']['sha256'] and b['native_index_sha256']==req['native_index']['sha256'] and b['verified_frame_set_sha256']==tool.digest(windows),'BOUNDARY_REQUEST_NATIVE_WINDOWS')
 import pyarrow.parquet as pq
 coordinates=pq.read_table(native/'coordinate_window.parquet',use_threads=False)
 need(coordinates.column_names==['security_id','locator'] and set(coordinates['security_id'].to_pylist())=={'SHARADAR:109467'},'NATIVE_COORDINATE_ONLY_SCHEMA')
 atoms=coordinates['locator'].to_pylist();need(len(atoms)==len(set(atoms)) and all(x.startswith('B54_REAL:') for x in atoms),'NAMESPACE1_COORDINATE_UNIQUENESS')
 # Same reuse-tool ordering: verify every source byte before creating any destination.
 dest=HERE/'runs/109467';need(not dest.exists(),'ISOLATED_INPUT_FRESH_ONLY');pending=HERE/('.reuse_pending_'+uuid.uuid4().hex);pending.mkdir()
 copied=[]
 for item in reuse['reuse']:
  src=tool.checked(item['source']);rel=Path(item['relative_path']);need(not rel.is_absolute() and '..' not in rel.parts,'ALLOWLIST_RELATIVE_PATH')
  dst=pending/rel;dst.parent.mkdir(parents=True,exist_ok=True);shutil.copyfile(src,dst)
  actual=pin(dst);need(all(actual[k]==item['source'][k] for k in ['bytes','sha256']),'REUSE_EXACT_BYTES')
  copied.append((rel,item['source']))
 checkpoint.load(pending/'109467/source_frame',full)
 (HERE/'runs').mkdir(exist_ok=True);os.rename(pending,dest)
 refs=[pin(dest/rel) for rel,_ in copied]
 return dict(native_pid=os.getpid(),status='ORIGINAL_C94_6794_AND_BOUNDARY_REQUEST_INPUT_REUSE_READBACK_PASS_NOT_FACTOR',request=reuse['request'],source_members=reuse['reuse'],destination_members=refs,original_binding=binding,rows=6794,coordinate_atoms=len(atoms),full_coordinate_rederivation='Original annual compute will prepare and require exact table.equals before first block',factor_calls=0,formal_credit=0)

def compute(plan):
 receipt=doc(HERE/'INPUT_REUSE_ACCEPTANCE.json')
 for ref in receipt['destination_members']:checked(ref)
 exit=doc(HERE/'native'/TASK/'gate.exit.json');launch=doc(HERE/'native'/TASK/'gate.launch.json');need(exit['source']=='OWN_SUBPROCESS_WAIT' and exit['native_exit']==0 and exit['reason'] is None and exit['pid']==launch['pid']==receipt['native_pid'] and exit['identity']==launch['identity'] and launch['argv'][-3:]==[str(HERE/'recover.py'),'gate',TASK],'GATE_NATIVE0_REQUIRED')
 source=GOAL/'technical_27_2024_memory_candidate_v1';sys.path.insert(0,str(source));import observe
 p=load(GOAL/'technical_ns2_production_candidate_v3/production.py','_firstblock_original_production')
 adapter=p.binding(OLD)
 monitor=observe.Monitor(HERE/'STAGES.jsonl',collect=False)
 result=observe.firstblock_compute(adapter,HERE,monitor)(NATIVE)
 need(result['complete'] is False and result['published']==1,'ONLY_ONE_NEW_ORIGINAL_BLOCK')
 folder=HERE/'runs/109467/109467';commits=sorted(folder.glob('block_*/COMMIT.json'));need(len(commits)==1 and not(folder/'READY.json').exists() and not(HERE/'runs/109467/READY.json').exists(),'ONE_COMMIT_NO_YEAR_READY')
 commit=doc(commits[0]);days=doc(OLD/'TARGETS.json')['targets'][str(NATIVE)];off=list(reversed(range(0,len(days),4)))[0];need(commits[0].parent.name==f'block_{off:03}' and commit['dates']==days[off:off+4] and commit['keys']==316*len(commit['dates']),'ORIGINAL_LATEST_FIRST_BLOCK_GEOMETRY')
 for ref in receipt['source_members']:checked(ref['source'])
 return dict(status='FIRSTBLOCK_COMPUTED_ONLY_PENDING_INDEPENDENT_NUMERIC_QA',pid=os.getpid(),result=result,commit=pin(commits[0]),keys=commit['keys'],states=commit['states'],stages=pin(HERE/'STAGES.jsonl'),all_year_complete=False,all_key_arithmetic=False,formal_credit=0)

def main():
 need(len(sys.argv)==3 and sys.argv[1] in ['gate','compute'] and sys.argv[2]==TASK,'EXACT_FIRSTBLOCK_PHASE_TASK');kind=sys.argv[1];plan=preflight();runtime(kind)
 with(HERE/'phase.lock').open('a')as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB)
  with(OLD/'owner.lock').open('r')as source_lock:
   fcntl.flock(source_lock,fcntl.LOCK_SH|fcntl.LOCK_NB)
   output=HERE/('INPUT_REUSE_ACCEPTANCE.json' if kind=='gate' else 'FIRSTBLOCK_RESULT.json');need(not output.exists(),'NO_RETRY_OR_OVERWRITE')
   result=globals()[kind](plan);save(output,result);print(json.dumps(result,ensure_ascii=False))
if __name__=='__main__':main()
