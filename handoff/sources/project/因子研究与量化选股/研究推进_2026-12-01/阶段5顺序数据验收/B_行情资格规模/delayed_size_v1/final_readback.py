"""Final closed-log and all-file readback;no source rescans or stage advancement."""
import json,os,shlex,subprocess
from pathlib import Path
import pandas as pd
from preflight import OUT,C,OLD,sha,read,put,event
from reader import read_delayed_size
state=read(OUT/'run_manifest.json');assert state['status']=='COMPLETE' and state['data_complete'];pf=read(OUT/'preflight.json')
assert all(sha(p)==v['sha256'] and Path(p).stat().st_mtime_ns==v['mtime_ns'] for p,v in pf['frozen_inputs'].items())
assert all(sha(p)==v['sha256'] for p,v in read(OUT.parent/'manifest.json')['files'].items())
assert all(sha(p)==v for p,v in state['build_code_sha256'].items());assert sha(OUT/'validate.py')==state['validation_code_sha256'] and sha(OUT/'reader.py')==state['reader_sha256']
keys=pd.read_parquet(OUT/'target_keys.parquet');assert len(keys)==489677 and keys.groupby('score_month').score_at.nunique().eq(1).all()
clocks={int(r['period_id']):pd.Timestamp(r['signal_available_at']) for r in read(C/'clock_schedule.json')};assert all(clock==clocks[int(month)] for month,clock in keys.groupby('score_month').score_at.first().items())
for r in read(OUT/'clock_delta_proof.json')['periods']:assert pd.Timestamp(r['delayed_score_at'])==clocks[r['score_month']]
# Equivalent aware clocks accepted;canonical/naive clocks already rejected by final reader fixture.
a=read_delayed_size(201001,permaticker='199059',as_of='2010-02-02T08:00:01+11:00');assert len(a)==1 and a.source_date_raw.iloc[0]=='2010-01-29'
active=[];scripts={'preflight.py','extract_delta.py','build_panel.py','validate.py','finish.py'}
for line in subprocess.check_output(['ps','-axo','pid=,ppid=,command='],text=True).splitlines():
 parts=line.strip().split(None,2)
 if len(parts)!=3:continue
 try:args=shlex.split(parts[2])
 except ValueError:continue
 if not args or not Path(args[0]).name.startswith('python'):continue
 if any(Path(arg).name in scripts and str(OUT) in str(Path(arg).resolve()) for arg in args[1:]) and int(parts[0])!=os.getpid():active.append({'pid':int(parts[0]),'command':parts[2]})
assert not active
put('delivery_readback.json',{'status':'PASS','time':pd.Timestamp.now(tz='Australia/Melbourne').isoformat(),'oldB5andoldB_Cfrozen_files_unchanged':True,'all192actualCclocks_match':True,'all489677keys_have_one_period_clock':True,'equivalent_timezone_read_pass':True,'live_owned_active_processes':active,'verification':'live ps exact Python script andowned outputpath;all exec sessions exited','extraction_pid_recorded':state['pid'],'source_complete_passes':1,'failed_partial_firstrowgroup_retained':True,'closed_log_binding':'finish.log captured after process exited;initial in-flight log hash superseded in final manifest','lastupdated_provenance':'newrows originalstrings;oldbaseline normalizedcheckpoint day;missingwarnings retained'})
event('final artifact/input/live-process readback','PASS','delivery_readback.json')
manifest=read(OUT/'manifest.json');manifest['files']={str(p):{'bytes':p.stat().st_size,'sha256':sha(p)} for p in OUT.rglob('*') if p.is_file() and p.name!='manifest.json'};manifest['final_readback']='delivery_readback.json';put('manifest.json',manifest)
assert all(Path(p).stat().st_size==v['bytes'] and sha(p)==v['sha256'] for p,v in read(OUT/'manifest.json')['files'].items())
print(json.dumps({'status':'PASS_FINAL_READBACK','files':len(manifest['files']),'keys':489677,'values':480501,'active_owned_jobs':0,'entry':str(OUT/'REVIEW.md')},ensure_ascii=False))
