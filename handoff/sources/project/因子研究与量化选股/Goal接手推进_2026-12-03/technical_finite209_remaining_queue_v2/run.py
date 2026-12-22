"""Thin existing-phase finite queue: one <=4-date producer, then gone/cold storage, no formula retry."""
from pathlib import Path
import ast,fcntl,json,os,sys
import api
HERE=Path(__file__).resolve().parent;SOURCE=HERE.parent/'fiscal_partial_recovery/supervise.py'
def phase(scope,kind):
 task=api.doc(scope/'PLAN.json')['task'];assert not(scope/'native'/task/(kind+'.launch.json')).exists(),'NO_AUTO_RETRY'
 for key in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','ARROW_NUM_THREADS','VECLIB_MAXIMUM_THREADS']:os.environ[key]='2'
 m=api.module(SOURCE,'_finite209_original_phase');m.HERE=scope
 source=SOURCE.read_text();node=next(n for n in ast.parse(source).body if isinstance(n,ast.FunctionDef)and n.name=='phase');text=ast.get_source_segment(source,node);old="cap=(3 if kind=='compute' else 2)*(1<<30)";rss='rss=group_rss().get(child.pid,0)';assert text.count(old)==text.count(rss)==1
 sys.path.insert(0,str(HERE.parent/'technical_27_2024_memory_candidate_v1'));import observe;m.CURRENT_SUPERVISOR_RSS=observe.current_rss;m.OUTPUT_BYTES=lambda:sum(p.stat().st_size for p in HERE.rglob('*')if p.is_file()and '__pycache__'not in p.parts)
 exec(compile(text.replace(old,'cap=1<<30').replace(rss,'rss=group_rss().get(child.pid,0)+CURRENT_SUPERVISOR_RSS()').replace('if rss>cap or time.monotonic()-start>7200 or log.tell()>16*(1<<20):','if rss>cap or OUTPUT_BYTES()>256<<20 or time.monotonic()-start>7200 or log.tell()>16*(1<<20):'),str(SOURCE)+':finite209_total1GiB','exec'),vars(m));m.phase(task,kind)

def budget():
 # Only this isolated plan's generated files; no whole-disk scan, old evidence untouched.
 sizes=[(str(p),p.stat().st_size)for p in HERE.rglob('*')if p.is_file()and'__pycache__'not in p.parts]
 total=sum(n for _,n in sizes);assert total<=256<<20,('ISOLATED_FINITE_YEAR_256MiB',total)
 return total

def accepted(scope):
 chain=api.phase_evidence(scope,'storage','STORAGE_RESULT.json');r=api.doc(scope/'STORAGE_RESULT.json');p=api.doc(scope/'PLAN.json');assert r['days']==p['pending_days']and r['keys']==p['new_finite_keys']and r['full265_complete']is False
 api.checked(r['commit']);commit=api.doc(r['commit']['path']);assert commit['keys']==r['keys']and commit['states']==r['states']and commit['tables']==r['tables']and commit['window']==p['window']
 for ref in list(r['tables'].values())+[p['window']]:api.checked(ref)
 api.phase_evidence(scope,'compute','NUMERICAL_RESULT.json');api.phase_evidence(scope,'prepare','PREPARED.json')
 assert r['logical_admission']['whole_block_admission']and r['logical_admission']['full_expanded_arrow_bytes']<=128<<20
 return dict(scope=p['id'],keys=r['keys'],storage=chain,commit=r['commit'])

def verify_compute(scope):
 api.phase_evidence(scope,'compute','NUMERICAL_RESULT.json');p=api.doc(scope/'PLAN.json');n=api.doc(scope/'NUMERICAL_RESULT.json');assert n['days']==p['pending_days']and n['keys']==p['new_finite_keys']
 order=[s for s in p['sources']if not s.startswith('QLIB::')]+[s for s in p['sources']if s.startswith('QLIB::')]
 for item in n['records']:
  d=item['day'];result=api.doc(api.checked(item['result']));api.checked(item['wire']);assert result['keys']==209 and result['day']==d and result['original_numeric_samples']==len(p['sample_keys'][d])
  events=[json.loads(line)for line in(scope/'days'/d/'SOURCE_EVENTS.jsonl').read_text().splitlines()];assert[x['source_id']for x in events if x['stage']=='source_enter']==order==[x['source_id']for x in events if x['stage']=='source_return']and all(x['stage']!='source_error'for x in events),'EXACT_188_SOURCE_OPERATOR_EVENTS'

def cleanup(scope):
 receipt=scope/'NEW_RAW_CLEANUP.json'
 if receipt.exists():
  prior=api.doc(receipt)
  for ref in prior['removed_new_raw']:assert not Path(ref['path']).exists(),'CLEANUP_DRIFT'
  return
 adopted=accepted(scope);r=api.doc(scope/'STORAGE_RESULT.json');refs=r['raw_refs'];allowed={scope/'days'/d/'GROUP.jsonl'for d in r['days']}
 assert{Path(ref['path'])for ref in refs}==allowed and len(refs)==len(allowed)
 for ref in refs:api.checked(ref)
 # Only just-created raw outputs; lossless native storage0 already exists and hashes bind all tables.
 for ref in refs:Path(ref['path']).unlink()
 api.save(receipt,dict(status='ONLY_NEW_RAW_REMOVED_AFTER_LOSSLESS_NATIVE_COLD0',removed_new_raw=refs,cold=adopted))

def advance(scope):
 p=api.doc(scope/'PLAN.json');task=p['task']
 if(scope/'STORAGE_RESULT.json').exists():result=accepted(scope);cleanup(scope);return result
 for kind,resultname in [('prepare','PREPARED.json'),('compute','NUMERICAL_RESULT.json')]:
  if not(scope/'native'/task/(kind+'.launch.json')).exists():phase(scope,kind)
  api.phase_evidence(scope,kind,resultname)
 verify_compute(scope);budget()
 if not(scope/'native'/task/'storage.launch.json').exists():phase(scope,'storage')
 result=accepted(scope);cleanup(scope);budget();return result

def main():
 assert len(sys.argv)==2 and sys.argv[1]in['preflight','pilot','continue'];mode=sys.argv[1];plan=api.control_checks()
 if mode=='preflight':
  for b in plan['blocks']:api.bound(HERE/'scopes'/b['id'])
  print('STATIC_ALL62_FINITE246_DATES_ONLY_NO_FORMULA');return
 with(HERE/'QUEUE.lock').open('a')as lock:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
  selection=api.doc(HERE/'ROOT_SELECTION.json');assert selection['code_release']==api.pin(HERE/'CODE_RELEASE.json')and selection['plan']==api.pin(HERE/'PLAN.json')and selection['status']=='ROOT_FINITE209_BOUNDED_PILOT_SELECTED'
  blocks=plan['blocks'][:1]
  if mode=='continue':
   adopted=api.doc(HERE/'ROOT_PILOT_ADOPTION.json');pilot=accepted(HERE/'scopes'/plan['blocks'][0]['id']);assert adopted['status']=='ROOT_FINITE209_PILOT_COLD0_ADOPTED_CONTINUE_SINGLE_LANE'and adopted['pilot']==pilot and adopted['plan']==api.pin(HERE/'PLAN.json')and adopted['code_release']==api.pin(HERE/'CODE_RELEASE.json');blocks=plan['blocks']
  records=[]
  try:
   for b in blocks:
    budget();records.append(advance(HERE/'scopes'/b['id']));(HERE/'PROGRESS.json').write_text(json.dumps(dict(status='FINITE_ONLY_NOT_YEAR265',scopes=len(records),keys=sum(x['keys']for x in records),records=records),indent=2)+'\n')
   name='PILOT_TERMINAL.json'if mode=='pilot'else'TERMINAL.json'
   if not(HERE/name).exists():api.save(HERE/name,dict(status='WAIT_ROOT_FINITE_PILOT_COLD0'if mode=='pilot'else'FINITE246_DAYS_COMPLETE_WAIT_ROOT_NOT265_YEAR',records=records,keys=sum(x['keys']for x in records),formal_credit=0))
  except BaseException as exc:
   if not(HERE/'FAILED.json').exists():api.save(HERE/'FAILED.json',dict(status='FAILED_PRESERVE_NO_AUTORETRY',error=repr(exc)))
   raise
if __name__=='__main__':main()
