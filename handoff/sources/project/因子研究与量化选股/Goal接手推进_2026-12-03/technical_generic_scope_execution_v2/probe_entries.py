"""Real native import/path probes only; root recover denies parquet/npy/npz opens."""
from pathlib import Path
import json,subprocess,sys,time
import generic as g
HERE=g.HERE
records=[]
for bucket,year in [(0,'2010'),(63,'2025')]:
 own=HERE/'scopes'/f'bucket_{bucket:02d}'/year;script=own/'recover.py';start=time.monotonic();command=[sys.executable,'-B',str(script),'probe','scope'];child=subprocess.Popen(command,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True);out,err=child.communicate(timeout=45);record=dict(pid=child.pid,source='OWN_SUBPROCESS_WAIT',native_exit=child.returncode,argv=command,seconds=time.monotonic()-start,stdout=out,stderr=err,entry_pin=g.pin(script),effects=False);records.append(record)
 assert child.returncode==0,(out,err)
 result=json.loads(out);assert result['entry']==str(HERE/'recover.py') and result['own']==str(own) and result['bucket']==bucket and result['year']==year;assert result['expected_label']==f'FROZEN_INDEPENDENT_PRICE_EXPECTED_{year}_BUCKET{bucket}' and result['check_label']==f'{year}_BUCKET{bucket}_SINGLE_NATIVE_STRUCTURE_AND_FROZEN_SAMPLES_PASSED';assert result['quote_reads']==result['oracle_calls']==result['production_calls']==0
result=dict(status='TWO_REAL_NATIVE_PINNED_ENTRY_IMPORT_PROBES_PASSED',records=records,denied_open_suffixes=['.parquet','.npy','.npz'],oracle_main_called=False,producer_called=False,effects=False)
with (HERE/'PROBE_RESULTS.json').open('x') as f:json.dump(result,f,ensure_ascii=False,indent=2)
print(json.dumps(dict(status=result['status'],native_exits=[x['native_exit'] for x in records],pids=[x['pid'] for x in records],quote_reads=0)))
