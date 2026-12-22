from pathlib import Path
import sys,json,os
import generic as g
def main(own):
 kind,task=sys.argv[1:]
 if kind=='probe':
  def no_market(event,args):
   if event=='open' and isinstance(args[0],(str,bytes,os.PathLike)) and Path(os.fsdecode(args[0])).suffix in {'.parquet','.npy','.npz'}:raise PermissionError('PROBE_NO_MARKET_OR_ARRAY_READ')
  sys.addaudithook(no_market)
 g.release();scope=g.verify_binding(own)
 if kind=='probe':
  expected=g.bound('expected',own);adapter=g.bound('adapter',own)
  print(json.dumps(dict(status='PINNED_ENTRY_PATH_IMPORT_PROBE_PASSED_NO_ORACLE',entry=str(Path(__file__).resolve()),own=str(own),year=scope['year'],bucket=scope['bucket'],expected_label=expected.PROJECTED_STATUS,check_label=adapter.PROJECTED_STATUS,quote_reads=0,oracle_calls=0,production_calls=0)));return
 if kind=='expected':
  assert task=='scope';g.bound('expected',own).main()
 elif kind in ['compute','check']:
  native=int(task.split('_')[0]);target=json.loads((own/'TARGETS.json').read_bytes());assert str(native) in target['targets'];adapter=g.bound('adapter',own)
  if kind=='compute':
   result=adapter.compute(native);out=own/'segments';out.mkdir(exist_ok=True)
   g.save(out/(task+'.json'),dict(pid=os.getpid(),native=native,result=result,effects=False))
  else:print(json.dumps(adapter.check(native,allow_empty=True)))
 else:raise ValueError(kind)
