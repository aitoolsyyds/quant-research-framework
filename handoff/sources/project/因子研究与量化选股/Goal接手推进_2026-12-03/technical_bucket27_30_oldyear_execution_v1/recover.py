from pathlib import Path
import importlib.util,json,sys,os
import generic as g
SHARED=Path(__file__).resolve().parent.parent/'technical_generic_scope_execution_v2'
sp=importlib.util.spec_from_file_location('_shared_oldyear27_30_recover',SHARED/'recover.py');_m=importlib.util.module_from_spec(sp);sp.loader.exec_module(_m)
def main(own):
 if sys.argv[1:]!=['probe','scope']:return _m.main(own)
 release=json.loads((g.HERE/'RELEASE.json').read_bytes());allowed={r['path']for r in release['pins']if Path(r['path']).suffix=='.npz'}
 def no_quote(event,args):
  if event=='open'and isinstance(args[0],(str,bytes,os.PathLike)):
   p=Path(os.fsdecode(args[0]));suffix=p.suffix
   if suffix in{'.parquet','.npy'}or(suffix=='.npz'and str(p)not in allowed):raise PermissionError('PROBE_ONLY_PINNED_QUALIFICATION_METADATA_NO_QUOTES')
 sys.addaudithook(no_quote);g.release();scope=g.verify_binding(own);expected=g.bound('expected',own);adapter=g.bound('adapter',own)
 print(json.dumps(dict(status='OLDYEAR28_SHARED_V2_PINNED_ENTRY_PROBE_NO_QUOTES',entry=str(SHARED/'recover.py'),bridge_entry=str(Path(__file__).resolve()),own=str(own),year=scope['year'],bucket=scope['bucket'],expected_label=expected.PROJECTED_STATUS,check_label=adapter.PROJECTED_STATUS,qualification_npz_is_metadata=True,quote_reads=0,oracle_calls=0,production_calls=0)))
