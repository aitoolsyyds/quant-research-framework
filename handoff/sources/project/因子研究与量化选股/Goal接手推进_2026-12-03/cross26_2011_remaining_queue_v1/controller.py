"""One lane, original cross26 functions and native phase; no official writes."""
from pathlib import Path
import ast,json,hashlib,sys,importlib.util,os,fcntl
H=Path(__file__).resolve().parent;G=H.parent;P=G/'cross26_remaining_years_preparation_v1';FIRST=P/'2011/bucket_00';SUP=G/'fiscal_partial_recovery/supervise.py';PHASES=['metadata','bind','expected','promotion','compute','check']
def need(v,m):
 if not v:raise ValueError(m)
def pin(path):
 p=Path(path).resolve();h=hashlib.sha256()
 with p.open('rb')as f:
  for b in iter(lambda:f.read(1<<20),b''):h.update(b)
 return dict(path=str(p),bytes=p.stat().st_size,sha256=h.hexdigest())
def doc(p):return json.loads(Path(p).read_bytes())
def checked(ref):need(pin(ref['path'])==ref,'PIN_DRIFT:'+ref['path']);return Path(ref['path'])
def save(p,x):
 p=Path(p);p.parent.mkdir(parents=True,exist_ok=True)
 with p.open('x')as f:json.dump(x,f,ensure_ascii=False,indent=2);f.write('\n')
 return pin(p)
def load(path,name):
 s=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m
def entry():return load(P/'entry.py','_frozen_year_cross26_entry')
def jobs():
 for r in doc(H/'RELEASE.json')['pins']:checked(r)
 rows=doc(H/'PLAN.json')['jobs'];need(len(rows)==63 and {r['bucket']for r in rows}==set(range(1,64))and sum(r['keys']for r in rows)==15642042,'EXACT63_YEAR2011')
 for r in rows:need(Path(r['owner'])==P/'2011'/f'bucket_{r["bucket"]:02d}'and r['year']=='2011','EXCLUSIVE_SCOPE_OWNER')
 return rows
def job(task):
 matches=[r for r in jobs()if r['scope']==task];need(len(matches)==1,'DECLARED_TASK_ONLY');return matches[0]
def native(directory,kind,argv=None):
 d=Path(directory);l=doc(d/(kind+'.launch.json'));e=doc(d/(kind+'.exit.json'));need(e['source']=='OWN_SUBPROCESS_WAIT'and e['native_exit']==0 and e['reason']is None and e['pid']==l['pid']and e['identity']==l['identity']and e['peak_sampled_rss']<=l['rss_cap']==1<<30,'REAL_NATIVE_WAIT_ZERO_IDENTITY_CAP')
 if argv is not None:need(l['argv']==argv,'EXACT_PHASE_ARGV')
 return l,e
def argv(task,kind):
 own=Path(job(task)['owner']);prefix=['/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python','-B','-u']
 return prefix+([str(own/'build_expected.py')]if kind=='expected'else[str(H/'recover.py'),kind,task])
def result_closure(own,keys,compute_pid):
 r=doc(own/'REQUEST.json');g=doc(own/'GOLD_READY.json');result=doc(own/'production_output/RESULT_READY.json');receipt=doc(own/'CHECK_RECEIPT.json');samples=doc(own/'PRESPECIFIED_SAMPLES.json')
 need(g['request']==pin(own/'REQUEST.json')and g['sample_plan']==pin(own/'PRESPECIFIED_SAMPLES.json')and g['input_capsule']==pin(own/'shared_market/INPUT_READY.json')and g['adapter']==pin(own/'build_expected.py'),'GOLD_EXACT_SOURCE_BINDING');need(g['sample_count']==len(g['values'])==samples['sample_count']and {tuple(v['key'])for v in g['values']}=={tuple(v['key'])for v in samples['samples']},'ALL_FIXED_INDEPENDENT_SAMPLES')
 need(result['native_pid']==compute_pid and result['request']==pin(own/'REQUEST.json')and result['shared_manifest']==pin(own/'shared_market/INPUT_READY.json')and result['output_scope']==r['scope']and result['sources']==26 and result['keys']==keys,'EXACT_PRODUCTION_READY')
 need(receipt['status']=='passed'and receipt['complete']is True and receipt['scope']==r['scope']and receipt['full_keys']==keys and receipt['independent_samples']==g['sample_count']and receipt['differences']==0 and receipt['states']==result['states']and sum(result['states'].values())==keys,'ORIGINAL_FULLGRID_SAMPLE_CHECK')
 files=result['files'];need(len(files)%2==0 and len({f['path']for f in files})==len(files)and all(Path(f['path']).parent==own/'production_output'for f in files),'DISJOINT_OUTPUT_PARTS')
 for f in files:checked(f)
 need(sum(f['bytes']for f in files)<256*(1<<20),'OUTPUT256MIB_UNCHANGED')
 for f in doc(own/'shared_market/INPUT_READY.json')['files']:checked(f)
 return [pin(own/x)for x in ['REQUEST.json','PRESPECIFIED_SAMPLES.json','INPUT_QA.json','EXPECTED_CANDIDATE.json','GOLD_READY.json','shared_market/INPUT_READY.json','production_output/RESULT_READY.json','CHECK_RECEIPT.json']]+files

def gate():
 adoption=H/'ROOT_BUCKET00_ADOPTION.json';need(adoption.exists(),'WAIT_ROOT_BUCKET00_FULLCHECK_ADOPTION');a=doc(adoption);need(a['status']=='ROOT_ACCEPTED_CROSS26_2011_BUCKET00_FULL_PRODUCTION_AND_CHECK'and a['scope']==dict(year='2011',bucket=0)and a['formal_post_required']is False,'EXACT_ROOT_SCOPE_ADOPTION')
 root=G/'cross26_2011_production_execution_v1';d=root/'native/cross26.2011.bucket00.production'
 for kind in ['compute','check']:
  expected=['/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python','-B','-u',str(root/'recover.py'),kind,'cross26.2011.bucket00.production'];native(d,kind,expected)
 for name,path in [('result_ready',FIRST/'production_output/RESULT_READY.json'),('check_receipt',FIRST/'CHECK_RECEIPT.json'),('compute_exit',d/'compute.exit.json'),('check_exit',d/'check.exit.json'),('controller_terminal',root/'TERMINAL.json')]:need(a[name]==pin(path),'ROOT_EXACT_FIRST_EVIDENCE:'+name)
 result_closure(FIRST,293202,doc(d/'compute.exit.json')['pid']);need(doc(root/'TERMINAL.json')['status']=='PRODUCTION_ORIGINAL_STREAMCHECK_NATIVE0_WAIT_ROOT_ADOPTION_NOT_POSTED','FIRST_CONTROLLER_COMPLETE');return pin(adoption)

def phase_source():
 raw=SUP.read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef)and n.name=='phase');text=ast.get_source_segment(raw,node);old="cap=(3 if kind=='compute' else 2)*(1<<30)";need(text.count(old)==1,'ORIGINAL_RSS_SITE');text=text.replace(old,'cap=1<<30');old="command=['/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python','-B','-u',str(HERE/'recover.py'),kind,task]";need(text.count(old)==1,'ORIGINAL_ARGV_SITE');return text.replace(old,'command=QUEUE_ARGV(task,kind)')
def dispatcher(kind,task):
 r=job(task);own=Path(r['owner']);m=entry()
 if kind=='metadata':
  sys.path.insert(0,str(P));factory=load(P/'scope_factory.py','_frozen_year_scope_factory');need(not own.exists(),'NO_METADATA_OVERWRITE');factory.materialize_scope('2011',r['bucket'],own);return
 if kind=='bind':m.bind_same_year_capsule(FIRST,own);return
 if kind=='promotion':
  d=H/'native'/task;m.promote_expected(own,pin(d/'expected.launch.json'),pin(d/'expected.exit.json'));return
 if kind=='compute':gate();m.compute(own);return
 if kind=='check':m.check_stream(own,pin(H/'native'/task/'compute.exit.json'));return
 raise ValueError('DECLARED_ORIGINAL_PHASE_ONLY')

def phase_outputs(task,kind):
 r=job(task);own=Path(r['owner']);m=entry();request,b=m.context(own)
 if kind=='metadata':return [pin(own/'SCOPE_RELEASE.json')]+doc(own/'SCOPE_RELEASE.json')['pins']
 if kind=='bind':
  source=doc(FIRST/'shared_market/INPUT_READY.json');cp=doc(own/'shared_market/INPUT_READY.json');qa=doc(own/'INPUT_QA.json');need(qa['capsule']==pin(own/'shared_market/INPUT_READY.json')and cp['request']==b['request']and cp['model']==request['input']and cp['shape']==source['shape']and cp['native_columns']==source['native_columns']and cp['read_ledger']==source['read_ledger'],'EXACT_IMMUTABLE_YEAR_CARRIER')
  need(cp['year_input_reuse']['source_capsule']==pin(FIRST/'shared_market/INPUT_READY.json')and cp['year_input_reuse']['source_qa']==pin(FIRST/'INPUT_QA.json')and cp['year_input_reuse']['no_new_quote_reads']is True and cp['year_input_reuse']['no_new_prepare']is True,'ACTUAL_NO_NEW_PREPARE_PROVENANCE')
  for a,bfile in zip(source['files'],cp['files'],strict=True):
   checked(a);checked(bfile);need(a['sha256']==bfile['sha256']and a['bytes']==bfile['bytes']and Path(a['path']).stat().st_ino==Path(bfile['path']).stat().st_ino and Path(a['path']).stat().st_dev==Path(bfile['path']).stat().st_dev,'SAME_IMMUTABLE_INODE')
  return [pin(own/'INPUT_QA.json'),pin(own/'shared_market/INPUT_READY.json')]+cp['files']
 if kind=='expected':
  c=doc(own/'EXPECTED_CANDIDATE.json');s=doc(own/'PRESPECIFIED_SAMPLES.json');need(c['request']==pin(own/'REQUEST.json')and c['sample_plan']==pin(own/'PRESPECIFIED_SAMPLES.json')and c['input_capsule']==pin(own/'shared_market/INPUT_READY.json')and c['adapter']==pin(own/'build_expected.py')and c['sample_count']==len(c['values'])==s['sample_count']and {tuple(x['key'])for x in c['values']}=={tuple(x['key'])for x in s['samples']}and c['production_operators_imported']is False and c['production_factor_results_opened']is False,'INDEPENDENT_EXPECTED_COMPLETE');return [pin(own/'EXPECTED_CANDIDATE.json')]
 if kind=='promotion':
  c=doc(own/'EXPECTED_CANDIDATE.json');g=doc(own/'GOLD_READY.json');need(all(g[k]==v for k,v in c.items())and g['input_qa']==pin(own/'INPUT_QA.json')and g['independent_launch']==pin(H/'native'/task/'expected.launch.json')and g['independent_exit']==pin(H/'native'/task/'expected.exit.json'),'REAL_ORIGINAL_PROMOTION');return [pin(own/'GOLD_READY.json')]
 if kind=='compute':
  ready=doc(own/'production_output/RESULT_READY.json');e=doc(H/'native'/task/'compute.exit.json');need(ready['native_pid']==e['pid']and ready['request']==pin(own/'REQUEST.json')and ready['keys']==r['keys']and ready['sources']==26 and ready['shared_manifest']==pin(own/'shared_market/INPUT_READY.json'),'REAL_ORIGINAL_COMPUTE_READY')
  for f in ready['files']:checked(f)
  return [pin(own/'production_output/RESULT_READY.json')]+ready['files']
 if kind=='check':return result_closure(own,r['keys'],doc(H/'native'/task/'compute.exit.json')['pid'])
 raise ValueError('PHASE_NOT_DECLARED')

def receipt_state(directory,kind):
 d=Path(directory)
 if(d/(kind+'.exit.json')).exists():return 'VALIDATE_NATIVE_RESULT'
 if any((d/(kind+x)).exists()for x in ['.log','.launch.json']):return 'INTERRUPTED_NO_AUTO_RETRY'
 return 'FRESH'
def run_scope(r,phase):
 task=r['scope'];d=H/'native'/task;done=H/'verified'/(task+'.json')
 if done.exists():
  proof=doc(done)
  for f in proof['evidence']:checked(f)
  need(proof['scope']==task and proof['keys']==r['keys'],'EXACT_PRIOR_SCOPE');checked(proof['controller_adoption'])
  for kind in PHASES:
   native(d,kind,argv(task,kind));need(doc(d/(kind+'.EVIDENCE.json'))['outputs']==phase_outputs(task,kind),'REPLAY_FULL_PHASE_CLOSURE')
  return 'REUSED_REVERIFIED'
 for kind in PHASES:
  status=receipt_state(d,kind);need(status!='INTERRUPTED_NO_AUTO_RETRY','INTERRUPTED_PHASE_PRESERVE:'+task+':'+kind)
  if status=='FRESH':phase(task,kind)
  native(d,kind,argv(task,kind));outputs=phase_outputs(task,kind);evidence=d/(kind+'.EVIDENCE.json')
  if evidence.exists():
   old=doc(evidence);need(old['outputs']==outputs and old['launch']==pin(d/(kind+'.launch.json'))and old['exit']==pin(d/(kind+'.exit.json')),'PRIOR_PHASE_EVIDENCE_DRIFT')
  else:save(evidence,dict(outputs=outputs,launch=pin(d/(kind+'.launch.json')),exit=pin(d/(kind+'.exit.json')),effects=False))
 refs=[]
 for kind in PHASES:
  record=doc(d/(kind+'.EVIDENCE.json'));refs.extend(record['outputs']+[record['launch'],record['exit'],pin(d/(kind+'.EVIDENCE.json'))])
 save(done,dict(status='REAL_ORIGINAL_COMPUTE_CHECK_CLOSED_NOT_POSTED',scope=task,keys=r['keys'],evidence=refs,controller_adoption=gate(),effects=False));return 'NEWLY_VERIFIED'
def preflight():
 rows=jobs();compile(phase_source(),str(SUP)+':queue_binding','exec');need(len({x['owner']for x in rows})==63,'UNIQUE_WRITERS');need(not any(Path(x['owner']).exists()for x in rows),'FRESH63_OWNERS_OR_USE_RUN_RESUME');return dict(status='QUEUE_CODE_PREFLIGHT_NOT_EXECUTION',scopes=63,keys=15642042,lanes=1,prepare_calls=0,first_root_adoption_present=(H/'ROOT_BUCKET00_ADOPTION.json').exists(),effects=False)
def main():
 args=sys.argv[1:]
 if args==['preflight']:print(json.dumps(preflight()));return
 need(args==['run'],'EXPLICIT_RUN_OR_PREFLIGHT');rows=jobs();adoption=gate()
 with(H/'queue.lock').open('a')as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB)
  need(not(H/'TERMINAL_FAILED.json').exists(),'PRIOR_QUEUE_FAILURE_PRESERVE_NO_AUTORETRY')
  for k in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS','ARROW_NUM_THREADS']:os.environ[k]='2'
  m=load(SUP,'_original_cross26_queue_phase');m.HERE=H;m.QUEUE_ARGV=argv;exec(compile(phase_source(),str(SUP)+':queue_binding','exec'),vars(m))
  completed=[]
  try:
   for r in rows:completed.append(dict(scope=r['scope'],result=run_scope(r,m.phase)))
  except BaseException as exc:
   save(H/'TERMINAL_FAILED.json',dict(status='QUEUE_FAILURE_PRESERVE_NO_AUTORETRY',completed=completed,error_type=type(exc).__name__,error=str(exc),effects=False));raise
  if not(H/'TERMINAL.json').exists():save(H/'TERMINAL.json',dict(status='ALL63_ORIGINAL_COMPUTE_CHECK_CLOSED_NOT_POSTED',keys=15642042,scopes=completed,controller_adoption=adoption,effects=False))
if __name__=='__main__':main()
