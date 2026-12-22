from pathlib import Path
import sys,json,ast,fcntl,importlib.util
HERE=Path(__file__).resolve().parent;sys.path.insert(0,str(HERE.parent));from scope_execution import pin,checked
if __name__=='__main__':
 with (HERE/'writer.lock').open('a') as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB)
  for ref in json.loads((HERE/'RELEASE.json').read_text())['pins']:checked(ref)
  source=HERE.parent.parent/'fiscal_partial_recovery/supervise.py';spec=importlib.util.spec_from_file_location('_existing_bound_cross26_lane',source);s=importlib.util.module_from_spec(spec);spec.loader.exec_module(s);s.HERE=HERE
  raw=source.read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=='phase');code=ast.get_source_segment(raw,node);needle="cap=(3 if kind=='compute' else 2)*(1<<30)";assert code.count(needle)==1;assert code.count('>7200')==1;code=code.replace(needle,'cap=1<<30').replace('>7200',">14400 or __import__('shutil').disk_usage(HERE).free<(8<<30)");exec(compile(code,str(source)+':exact_oneGiB_four_hour_diskguard','exec'),vars(s));progress=[]
  for job in json.loads((HERE/'QUEUE.json').read_text())['jobs']:
   task=f"cross26.{job['bucket']:02d}.2010";s.phase(task,'compute');s.phase(task,'check');folder=HERE/'outputs'/f"bucket_{job['bucket']:02d}";method=json.loads((folder/'CHECK_METHOD.json').read_text());assert method['keys']==job['keys']
   progress.append(dict(bucket=job['bucket'],keys=job['keys'],samples=312,method=pin(folder/'CHECK_METHOD.json'),check_exit=pin(HERE/'native'/task/'check.exit.json')));(HERE/'PROGRESS.json').write_text(json.dumps(progress,ensure_ascii=False,indent=2)+'\n')
  with (HERE/'TERMINAL.json').open('x') as f:json.dump(dict(status='OWNED_CROSS26_2010_SCOPES_COMPUTED_CHECKED_NOT_POSTED',scopes=len(progress),keys=sum(x['keys'] for x in progress),formal_posted=False,efficacy_authorized=False,effects=False),f,indent=2)
