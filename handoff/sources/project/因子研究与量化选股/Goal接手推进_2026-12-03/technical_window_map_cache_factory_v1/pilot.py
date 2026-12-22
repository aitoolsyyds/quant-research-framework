"""ROOT-only newnative pilot, no profiler/benchmark/baseline rerun."""
from pathlib import Path
import ast,json,sys,fcntl,os,importlib.util
H=Path(__file__).resolve().parent;G=H.parent;SOURCE=G/'fiscal_partial_recovery/supervise.py'
def preflight():
 from hashlib import sha256
 for r in json.loads((H/'RELEASE.json').read_bytes())['pins']:
  b=Path(r['path']).read_bytes();assert len(b)==r['bytes']and sha256(b).hexdigest()==r['sha256']
 p=json.loads((H/'PILOT_PLAN.json').read_bytes());own=Path(p['scope']['write_path']);native=p['native'];assert native==119400 and not(own/'runs'/str(native)).exists()and not(own/f'CHECK_{native}.json').exists()and not list((own/'segments').glob(f'{native}_segment*.json'))and not list((own/'native').glob(f'{native}*'))and not(H/'PILOT_VERIFIED.json').exists(),'FRESH_NATIVE_NO_RETRY';t=json.loads((own/'TARGETS.json').read_bytes());e=json.loads((own/'EXPECTED_READY.json').read_bytes());wanted=[r for r in e['expected_rows']+e['stc_expected_rows']if r['key'][1]==f'SHARADAR:{native}'and r['key'][0]in t['targets'][str(native)]];assert t['targets'][str(native)]==p['target_dates']and len(wanted)==4
 return p

def phase(own,task,kind):
 sp=importlib.util.spec_from_file_location('_original_private_cache_pilot_phase',SOURCE);m=importlib.util.module_from_spec(sp);sp.loader.exec_module(m);m.HERE=own;n=next(n for n in ast.parse(SOURCE.read_text()).body if isinstance(n,ast.FunctionDef)and n.name=='phase');code=ast.get_source_segment(SOURCE.read_text(),n);old="cap=(3 if kind=='compute' else 2)*(1<<30)";assert code.count(old)==1;code=code.replace(old,'cap=1<<30');old="command=['/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python','-B','-u',str(HERE/'recover.py'),kind,task]";assert code.count(old)==1;code=code.replace(old,"command=['/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python','-B','-u',str(PRIVATE_RECOVER),kind,task]");m.PRIVATE_RECOVER=H/'pilot_recover.py';exec(compile(code,str(SOURCE)+':private_factory_argv_only','exec'),vars(m));m.phase(task,kind)

def main():
 p=preflight()
 if sys.argv[1:]==['preflight']:print(json.dumps(dict(status='PRIVATE_CACHE_FACTORY_PILOT_PLAN_NOT_EXECUTED',native=p['native'],keys=p['keys'],samples=4,segments=3,rss_bytes=1<<30,threads=2,production_calls=0,effects=False)));return
 assert sys.argv[1:]==['run'],'ROOT_EXPLICIT_RUN_REQUIRED';own=Path(p['scope']['write_path']);native=p['native']
 with Path(p['lane_lock']).open('a')as lane, (own/'owner.lock').open('a')as owner:
  fcntl.flock(lane,fcntl.LOCK_EX|fcntl.LOCK_NB);fcntl.flock(owner,fcntl.LOCK_EX|fcntl.LOCK_NB);preflight()
  for n in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','ARROW_NUM_THREADS','VECLIB_MAXIMUM_THREADS']:os.environ[n]='2'
  for i in range(1,4):
   task=f'{native}_segment{i:03d}';phase(own,task,'compute');segment=json.loads((own/'segments'/(task+'.json')).read_bytes());assert segment['result']['published']<=12
   if segment['result']['complete']:break
  assert segment['result']['complete']and segment['result']['keys']==p['keys'];phase(own,str(native),'check');phase(own,str(native),'collect')
if __name__=='__main__':main()
