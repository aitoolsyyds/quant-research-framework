"""One explicit independent-expected phase only, existing1GiB supervisor."""
from pathlib import Path
import sys,os,json,ast,importlib.util,fcntl,hashlib
H=Path(__file__).resolve().parent

def main():
 assert len(sys.argv)==5 and sys.argv[1]=='expected';bucket=int(sys.argv[2]);year=sys.argv[3];mode=sys.argv[4]
 plan=json.loads((H/'PLAN.json').read_text());item=next(r for r in plan['records']if r['bucket']==bucket and r['year']==year);assert mode in['ns1','ns2'];own=Path(item['paths'][mode]['own'])
 for ref in json.loads((H/'RELEASE.json').read_text())['pins']:
  raw=Path(ref['path']).read_bytes();assert len(raw)==ref['bytes']and hashlib.sha256(raw).hexdigest()==ref['sha256']
 assert not any((own/n).exists()for n in['EXPECTED_READY.json','QUOTE_READ_STARTED.json','NAMESPACE_EXPECTED_RECEIPT.json','native']),'FRESH_EXPECTED_ONLY_RETAIN_FAILURE'
 with(own/'owner.lock').open('a')as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB)
  for k in['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','ARROW_NUM_THREADS','VECLIB_MAXIMUM_THREADS']:os.environ[k]='2'
  source=H.parent/'fiscal_partial_recovery/supervise.py';spec=importlib.util.spec_from_file_location('_independent_ns2_original_supervisor',source);s=importlib.util.module_from_spec(spec);spec.loader.exec_module(s);s.HERE=own
  n=next(n for n in ast.parse(source.read_text()).body if isinstance(n,ast.FunctionDef)and n.name=='phase');code=ast.get_source_segment(source.read_text(),n);old="cap=(3 if kind=='compute' else 2)*(1<<30)";assert code.count(old)==1
  exec(compile(code.replace(old,'cap=1<<30'),str(source)+':independent_ns2_oneGiB','exec'),vars(s));s.phase('scope','expected')
  e=json.loads((own/'native/scope/expected.exit.json').read_text());l=json.loads((own/'native/scope/expected.launch.json').read_text());r=json.loads((own/'NAMESPACE_EXPECTED_RECEIPT.json').read_text())
  assert e['pid']==l['pid']==r['native_pid']and e['identity']==l['identity']and e['native_exit']==0 and e['reason']is None and e['peak_sampled_rss']<=1<<30 and l['rss_cap']==1<<30
  print(json.dumps(dict(bucket=bucket,year=year,mode=mode,independent_expected_native_exit=0,numeric_cases=r['numeric_case_denominator'],factor_production_started=False,formal_credit=0)))
if __name__=='__main__':main()
