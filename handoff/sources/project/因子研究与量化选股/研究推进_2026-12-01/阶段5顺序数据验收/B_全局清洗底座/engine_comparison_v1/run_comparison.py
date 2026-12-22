"""Sequentialboundedfreshworkers,interleavedrepetitions;neverreopenoriginalsources."""
import sys,os,json,time,subprocess,statistics
from pathlib import Path
from prepare import OUT,put,sha
ENGINES=['python_pandas','arrow_duck_qc','duck_sql_hybrid','polars_stream_hybrid']

def launch(engine,mode,ident,threads=2,profile=False):
 cmd=[sys.executable,str(OUT/'bench_worker.py'),'--engine',engine,'--mode',mode,'--run-id',ident,'--threads',str(threads),'--batch','65536']
 if profile:cmd.append('--profile')
 start=time.time();process=subprocess.Popen(cmd,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True,env=dict(os.environ,PYTHONDONTWRITEBYTECODE='1',POLARS_MAX_THREADS=str(threads)))
 progress={'driver_pid':os.getpid(),'child_pid':process.pid,'run_id':ident,'engine':engine,'mode':mode,'state':'RUNNING','command':cmd};put('progress.json',progress)
 stdout,stderr=process.communicate();folder=OUT/'runs'/ident;(folder/'stdout.log').write_text(stdout);(folder/'stderr.log').write_text(stderr)
 receipt=json.loads((folder/'receipt.json').read_text())if(folder/'receipt.json').exists()else{'status':'FAIL_NO_RECEIPT','exit_code':process.returncode}
 receipt['worker_exit_code']=process.returncode;receipt['worker_launch_wall_seconds']=time.time()-start
 print(json.dumps({'run_id':ident,'status':receipt['status'],'seconds':receipt.get('wall_seconds'),'child_pid':process.pid}),flush=True)
 if process.returncode or receipt['status']!='PASS':
  put('progress.json',{**progress,'state':'FAILED','error_receipt':str(folder/'receipt.json')});raise RuntimeError('failed equivalentbenchmarkworker '+ident)
 return receipt

def main():
 if(OUT/'formal_runs.json').exists():raise RuntimeError('Formalresultalreadyexists;no automaticrerun')
 manifest=json.loads((OUT/'input_cache_manifest.json').read_text());assert manifest['original_rowgroups_read']==4
 bindings={str(OUT/n):sha(OUT/n)for n in ['bench_worker.py','converters.py','input_cache_manifest.json','golden_manifest.json']};put('harness_freeze.json',{'sha256':bindings,'original_rowgroup_budget':4,'formal_runs':40,'not_implementation':True})
 pilots=[]
 for threads in [1,2]:
  for engine in ENGINES:pilots.append(launch(engine,'strict76',f'pilot_t{threads}_{engine}',threads))
 put('tuning_pilots.json',{'runs':pilots,'selection':'2threadsformalto boundparallelinterference;pilot1/2settingsbothactuallyexecuted;notusedasreported5runmedians','batch_rows':65536})
 profiles=[]
 for engine in ENGINES:profiles.append(launch(engine,'strict76','profile_'+engine,2,True))
 put('profiles.json',{'runs':profiles,'all_excluded_from_formal_statistics':True})
 orders=[ENGINES,list(reversed(ENGINES)),ENGINES[1:]+ENGINES[:1],ENGINES[2:]+ENGINES[:2],[ENGINES[1],ENGINES[3],ENGINES[0],ENGINES[2]]]
 formal=[]
 for mode in ['strict76','layered128']:
  for rep,order in enumerate(orders):
   for engine in order:
    formal.append(launch(engine,mode,f'formal_{mode}_r{rep+1}_{engine}'));put('formal_runs.inprogress.json',formal)
 assert all(sha(p)==v for p,v in bindings.items()),'harnesschangedmidformal'
 put('formal_runs.json',{'status':'PASS_ALL_40_EQUIVALENT_RUNS','runs':formal,'interleaving':orders,'original_source_rowgroups_read':4,'no_original_source_access_inworkers':True,'harness_sha256':bindings})
 put('progress.json',{'state':'COMPLETE_FORMAL_RUNS','driver_pid':os.getpid(),'runs':len(formal),'data_cleaning_implementation_started':False});print('FORMAL_COMPARISON_COMPLETE',flush=True)
if __name__=='__main__':main()
