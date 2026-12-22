from pathlib import Path
import json,subprocess,sys,time,os,importlib.util
import generic as g
HERE=g.HERE
process_source=HERE.parent.parent/'本地自动流水线_2026-12-03/scheduler_v2/processes.py';sys.path.insert(0,str(process_source.parent));spec=importlib.util.spec_from_file_location('_oldyear_probe_existing_identity',process_source);proc=importlib.util.module_from_spec(spec);spec.loader.exec_module(proc)
def main():
 records=[]
 for bucket,year in[(27,'2010'),(27,'2023'),(30,'2010'),(30,'2023')]:
  own=HERE/'scopes'/f'bucket_{bucket}'/year;argv=[sys.executable,'-B',str(own/'recover.py'),'probe','scope'];start=time.monotonic();env=dict(os.environ)
  for key in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','ARROW_NUM_THREADS','VECLIB_MAXIMUM_THREADS']:env[key]='2'
  child=subprocess.Popen(argv,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True,env=env);identity=proc.process_identity(child.pid)
  try:out,err=child.communicate(timeout=45)
  except subprocess.TimeoutExpired:child.terminate();out,err=child.communicate(timeout=10);raise RuntimeError('PROBE_TIMEOUT:'+str(child.pid))
  r=dict(pid=child.pid,identity=identity,source='OWN_SUBPROCESS_WAIT',native_exit=child.returncode,argv=argv,seconds=time.monotonic()-start,stdout=out,stderr=err,quote_reads=0,oracle_calls=0,production_calls=0);records.append(r)
  assert child.returncode==0,(out,err)
  z=json.loads(out);assert z['entry']==str(HERE.parent/'technical_generic_scope_execution_v2/recover.py')and z['bridge_entry']==str(HERE/'recover.py')and z['own']==str(own)and z['bucket']==bucket and z['year']==year
  assert z['expected_label']==f'FROZEN_INDEPENDENT_PRICE_EXPECTED_{year}_BUCKET{bucket}'and z['quote_reads']==z['oracle_calls']==z['production_calls']==0
 with(HERE/'PROBE_RESULTS.json').open('x')as f:json.dump(dict(status='FOUR_NATIVE_PINNED_ABSOLUTE_ENTRY_PROBES0_NO_QUOTES_OR_ORACLE',records=records,quote_reads=0,oracle_calls=0,production_calls=0),f,ensure_ascii=False,indent=2)
 print(json.dumps(dict(native_exits=[r['native_exit']for r in records],pids=[r['pid']for r in records])))
if __name__=='__main__':main()
