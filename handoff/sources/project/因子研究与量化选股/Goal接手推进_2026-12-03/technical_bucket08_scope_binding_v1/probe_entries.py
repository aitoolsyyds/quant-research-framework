from pathlib import Path
import json,subprocess,sys,time
import generic as g
HERE=g.HERE;records=[]
for year in ['2010','2025']:
 own=HERE/'scopes/bucket_08'/year;argv=[sys.executable,'-B',str(own/'recover.py'),'probe','scope'];start=time.monotonic();child=subprocess.Popen(argv,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True);out,err=child.communicate(timeout=45);r=dict(pid=child.pid,source='OWN_SUBPROCESS_WAIT',native_exit=child.returncode,argv=argv,seconds=time.monotonic()-start,stdout=out,stderr=err,effects=False);records.append(r);assert child.returncode==0,(out,err)
 z=json.loads(out);assert z['entry']==str(HERE.parent/'technical_generic_scope_execution_v2/recover.py') and z['own']==str(own) and z['year']==year and z['bucket']==8 and z['expected_label']==f'FROZEN_INDEPENDENT_PRICE_EXPECTED_{year}_BUCKET8' and z['quote_reads']==z['oracle_calls']==z['production_calls']==0
result=dict(status='BUCKET8_SHARED_V2_REAL_ENTRY_PROBES_NATIVE0',records=records,prior_quote_clock_qa=True,quote_payload_reads_this_stage=0,oracle_calls=0,production_calls=0,effects=False)
with (HERE/'PROBE_RESULTS.json').open('x') as f:json.dump(result,f,ensure_ascii=False,indent=2)
print(json.dumps(dict(status=result['status'],native_exits=[x['native_exit'] for x in records],pids=[x['pid'] for x in records])))
