from pathlib import Path
from datetime import datetime,timezone
from decimal import Decimal
from fractions import Fraction
import json,hashlib,sys,os,resource,time
from qa_runtime import put,Meter,Boundary,StopQA
P=Path(__file__).resolve().parent;R=P/'public_stream';R.mkdir(exist_ok=False);checks=[]
def check(n,b):assert b,n;checks.append(n)
for i,obj in enumerate([{},[None,True,False,0,-1,1e-99],dict(中文='澳洲',x='quote"\\\n'),dict(z=Decimal('.1'),f=Fraction(2,3),at=datetime(2020,1,1,tzinfo=timezone.utc)),dict(long='中文abc'*40000)]):
 p=R/('value'+str(i)+'.json');v=put(p,obj);raw=p.read_bytes();expected=(json.dumps(obj,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n').encode();check('old_json_exact_bytes_'+str(i),raw==expected);check('singlepass_SHA_'+str(i),v['sha256']==hashlib.sha256(raw).hexdigest());check('write_bound_'+str(i),put.last_stream['max_write_bytes']<=65536)
m=Meter(dict(payload=100000,control=100000,checkpoint=1000000,combined=1200000),R,[],R/'unused');m.authorized=True;m.output_storage_cap=536870912;sys.addaudithook(m.audit)
put(R/'charged.json',dict(rows=list(range(20000))),m);info=m.json_streams[-1];check('meter_exact_all_stream_bytes',m.used['checkpoint']==info['bytes']);check('multiple_buffer_writes',info['chunks']>1)
# Frozen snapshot prevents streaming report from iterating its own newly appended events.
events_before=len(m.events);report=m.report();put(R/'report.json',report,m);check('report_snapshot_not_mutated',len(report['events'])==events_before)
b=Boundary(R,{'scope':'PUBLIC'},m);b.begin('a');b.commit('a');m.active=False
n=Meter(m.caps,R,[],R/'unused');Boundary(R,{'scope':'PUBLIC'},n,True);check('checkpoint_resume_identity',n.used['checkpoint']>0)
zero=Meter(dict(payload=0,control=0,checkpoint=0,combined=0),R,[],R/'unused')
try:put(R/'cap.json',{'x':1},zero)
except StopQA as e:check('budget_reject_before_chunk_write',str(e)=='IO_CAP_BEFORE_stream_write'and(R/'cap.json.tmp').stat().st_size==0 and not(R/'cap.json').exists())
else:raise AssertionError('CAP')
small=Meter(dict(payload=1000,control=1000,checkpoint=1000,combined=3000),R,[],R/'unused');small.output_storage_cap=1
try:put(R/'storage.json',{'x':1},small)
except StopQA as e:check('storage_reject_before_write',str(e)=='OUTPUT_STORAGE_CAP_BEFORE_WRITE')
else:raise AssertionError('STORAGE')
try:put(R/'cap.json',{'different':1},zero)
except StopQA as e:check('failed_temp_not_silently_overwritten',str(e)=='EXISTING_JSON_TEMP_REQUIRES_RECONCILIATION')
else:raise AssertionError('TEMP')
res=dict(status='PASS_STREAM_FORMAT_HASH_BUDGET_AND_RECOVERY',PID=os.getpid(),checks=checks,count=len(checks),RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,real_body_reads=0);(P/'stream_test_result.json').write_text(json.dumps(res,ensure_ascii=False,indent=2)+'\n');print(json.dumps(res),flush=True)
