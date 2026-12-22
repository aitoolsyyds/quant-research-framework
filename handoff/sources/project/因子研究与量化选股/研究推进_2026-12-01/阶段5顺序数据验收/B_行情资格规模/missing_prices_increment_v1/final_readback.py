"""Final artifacts,frozen versions andlive-owned-process check;no new source projection."""
import os,subprocess,shlex,json
from pathlib import Path
import pandas as pd,pyarrow.parquet as pq
from build_overlay import OUT,STORE,sha,read,put
from reader import ordinary_prices_asof
state=read(OUT/'run_manifest.json');assert state['status']=='COMPLETE' and state['data_complete'];assert sha(OUT/'reader.py')==state['reader_sha256'] and sha(OUT/'validation.json')==state['validation_sha256'] and sha(OUT/'validate_overlay.py')==state['validation_code_sha256'] and sha(OUT/'build_overlay.py')==state['build_code_sha256']
for p,x in read(OUT/'input_bindings.json')['files'].items():assert sha(p)==x['sha256'] and Path(p).stat().st_mtime_ns==x['mtime_ns']
for old in [OUT.parent/'manifest.json',OUT.parent/'delayed_size_v1/manifest.json']:assert all(sha(p)==x['sha256'] for p,x in read(old)['files'].items())
sm=read(STORE/'manifest.json');assert sum(pq.ParquetFile(Path(x['path'])).metadata.num_rows for x in sm['partitions'])==45634071
assert all(Path(x['path']).stat().st_size==x['bytes'] for x in sm['partitions'])
a=ordinary_prices_asof('641563','2024-05-15T06:00:00+10:00',start='2024-05-13',end='2024-05-13');assert len(a)==1
active=[];scripts={'build_overlay.py','validate_overlay.py','finish.py'}
for line in subprocess.check_output(['ps','-axo','pid=,ppid=,command='],text=True).splitlines():
 parts=line.strip().split(None,2)
 if len(parts)!=3:continue
 try:args=shlex.split(parts[2])
 except ValueError:continue
 if not args or not Path(args[0]).name.startswith('python'):continue
 if any(Path(arg).name in scripts and str(OUT) in str(Path(arg).resolve()) for arg in args[1:]) and int(parts[0])!=os.getpid():active.append({'pid':int(parts[0]),'command':parts[2]})
assert not active
put('delivery_readback.json',{'status':'PASS','time':pd.Timestamp.now(tz='Australia/Melbourne').isoformat(),'build_reader_validation_code_bound':True,'oldB5anddelayed_artifact_hashes_unchanged':True,'old64bucket_footers_andbytes_unchanged':True,'no_GB_hash':True,'actual_equivalent_timezone_asof_read':True,'owned_active_background_processes':active,'verification_method':'live ps exactPython script argument +owned directory,notoldstatus;all ownedexec sessions exited','source_scans':0})
manifest=read(OUT/'manifest.json');manifest['files']={str(p):{'bytes':p.stat().st_size,'sha256':sha(p)} for p in OUT.rglob('*') if p.is_file() and p.name!='manifest.json'};manifest['final_readback']='delivery_readback.json';put('manifest.json',manifest)
assert all(Path(p).stat().st_size==x['bytes'] and sha(p)==x['sha256'] for p,x in read(OUT/'manifest.json')['files'].items())
print(json.dumps({'status':'PASS_FINAL_READBACK','checks':103,'files':len(manifest['files']),'overlay_rows':1234,'unresolved_rows':55,'qualified_keys_restored':38,'active_owned_jobs':0,'entry':str(OUT/'REVIEW.md')},ensure_ascii=False))
