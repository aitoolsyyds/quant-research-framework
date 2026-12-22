from pathlib import Path
from datetime import datetime,date,timezone
import json,hashlib,sys,os,resource,time,importlib.util
import pyarrow as pa,pyarrow.parquet as pq
from qa_runtime import Meter,Boundary,put,StopQA
from qa_engine import run_answers
from run_independent import gate
P=Path(__file__).resolve().parent;F=P/'public_fixture';F.mkdir(exist_ok=False);start=time.monotonic();checks=[]
def pin(p):
 b=p.read_bytes();return dict(path=str(p.resolve()),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
sp=importlib.util.spec_from_file_location('independent',Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/C_D27全参考域Beta独立QA准备_v1/preparation_v2/independent_math.py'));math=importlib.util.module_from_spec(sp);sp.loader.exec_module(math)
for auth,code in [({'status':'PREPARATION'},{}),({'status':'CONTROLLER_AUTHORIZE_C_BETA_INDEPENDENT_ANSWERS_V4','code_manifest':{}},{'changed':True})]:
 try:gate(auth,code)
 except StopQA:checks.append('AUTHORITY_REJECT_PRE_PAYLOAD')
 else:raise AssertionError('BAD_AUTH')
months=['2020-10','2020-11','2020-12'];dates=[date(2020,10,30),date(2020,11,30),date(2020,12,31)];reference=[datetime(2020,11,2,21,tzinfo=timezone.utc),datetime(2020,12,1,21,tzinfo=timezone.utc),datetime(2021,1,4,21,tzinfo=timezone.utc)];calendar=[dict(session_date=str(x.date()),close=x.isoformat())for x in reference];daily=[]
for month,d,clock in zip(months,dates,reference):
 for i,v in enumerate([-.5,-.25,-.25]+[.1]*19):daily.append(dict(permaticker=i+1,date=d,price_index_return=v,return_status=0,field_issue_mask=0,assumed_available_at=clock,v16_file_ordinal=len(daily)))
ds=pa.schema([('permaticker',pa.int64()),('date',pa.date32()),('price_index_return',pa.float64()),('return_status',pa.uint8()),('field_issue_mask',pa.uint16()),('assumed_available_at',pa.timestamp('ns',tz='UTC')),('v16_file_ordinal',pa.uint64())]);dp=F/'daily.parquet';pq.write_table(pa.Table.from_pylist(daily,schema=ds),dp,row_group_size=22)
q=dict(domain='D_LOSSLESS_DAILY_PROJECTION',key='daily_0_0',bucket=0,source_RG=0,rows=66,source_reference=dict(RG=dict(file_row_start=0,row_group=0)),partitions=[dict(month=m,row_group=i,rows=22)for i,m in enumerate(months)],**pin(dp))
ms=pa.schema([('permaticker',pa.int64()),('month',pa.string()),('monthly_price_index_return_last_observed',pa.float64()),('monthly_return_status',pa.uint8()),('endpoint_field_issue_mask',pa.uint16()),('assumed_available_at',pa.timestamp('ns',tz='UTC')),('v16_bucket',pa.uint8()),('v16_file_ordinal',pa.uint64())]);history=[]
for native in [1,2]:
 for i,m in enumerate(months):history.append(dict(permaticker=native,month=m,monthly_price_index_return_last_observed=.1+i/100,monthly_return_status=0,endpoint_field_issue_mask=0,assumed_available_at=reference[i],v16_bucket=0,v16_file_ordinal=len(history)))
hp=F/'history.parquet';pq.write_table(pa.Table.from_pylist(history,schema=ms),hp);h=dict(domain='ACCEPTED_LAST120_MONTHLY',bucket=0,**pin(hp));target=F/'target.json';target.write_text(json.dumps([dict(permaticker=1),dict(permaticker=2)]));tp=dict(domain='ACCEPTED_TARGET_KEYS_ONLY_NOT_AGE_VALUES',**pin(target));w=dict(files=[q,h,tp]);root=F/'run';root.mkdir()
config=dict(source_files=1,monthly_files=1,daily_rows=66,namespace=22,targets=2,monthly_rows=6,decision='2021-01-04T21:00:00+00:00',daily_schema={f.name:str(f.type)for f in ds},monthly_schema=[(f.name,str(f.type))for f in ms],RSS=1073741824,permonth_seconds=30,target_month='2020-12',source_id='OSAP:2026.10:BetaTailRisk',project_version='ARTIFICIAL_ORCHESTRATION_FIXTURE_NOT_REAL')
caps=dict(payload=10485760,control=10485760,checkpoint=10485760,combined=31457280);meter=Meter(caps,root,[q['path'],h['path'],tp['path']],F/'no_calendar_body');sys.addaudithook(meter.audit)
try:dp.read_bytes()
except StopQA as e:assert str(e)=='PAYLOAD_BEFORE_GUARD';checks.append('ZERO_BODY_BEFORE_AUTHORIZED_FLAG')
else:raise AssertionError('NO_GATE')
meter.authorized=True;boundary=Boundary(root,{'fixture':'immutable_public_v1'},meter)
result=run_answers(w,root,meter,config,calendar,math,boundary);answers=json.loads((root/'answers/Beta_all_targets.json').read_bytes());assert len(answers)==2 and all(x['status']=='NATIVE_LT72_VALID_PAIRS'and x['pairs']==3 for x in answers);checks.append('ACTUAL_SINGLEPASS_STREAM_66ROWS_22CLASSES_2TARGETS_6HISTORYROWS')
assert all(v==1 for v in meter.payloadopens.values())and len(meter.payloadopens)==3;checks.append('SOURCE_HISTORY_TARGET_EACH_EXACTLY_ONE_DISKOPEN')
for m in months:
 z=json.loads((root/'answers'/('tail_'+m+'.json')).read_bytes());assert z['valid_rows']==22 and z['n']==3 and z['rank']==1 and z['population_classes']==22;checks.append('FULL_DOMAIN_INCLUSIVE_TIES_'+m)
try:dp.read_bytes()
except StopQA as e:assert str(e)=='D_PAYLOAD_REOPEN';checks.append('REOPEN_DENIED_BEFORE_SECOND_READ')
else:raise AssertionError('D_REOPEN')
put(root/'public_IO.json',meter.report(),meter);meter.active=False
# Restore only own checkpoints/vectors; no synthetic D payload may reopen.
m2=Meter(caps,root,[q['path'],h['path'],tp['path']],F/'no_calendar');m2.authorized=True;sys.addaudithook(m2.audit);bd=Boundary(root,{'fixture':'immutable_public_v1'},m2,True);run_answers(w,root,m2,config,calendar,math,bd);assert m2.payloadopens=={};checks.append('COMPLETE_STAGE_RESUME_ZERO_D_BODY_READ');m2.active=False
# Unknown/pending recovery and hard cap checks are local and cannot open data.
bad=F/'pending';bad.mkdir();m3=Meter(caps,bad,[],F/'unused');bd=Boundary(bad,{},m3);bd.begin('uncommitted')
try:Boundary(bad,{},m3,True)
except StopQA:checks.append('PENDING_CHECKPOINT_HELD_NO_AUTOREPLAY')
else:raise AssertionError('PENDING_ACCEPTED')
try:Meter(dict(payload=0,control=0,checkpoint=0,combined=0),root,[],F/'unused').charge('payload',1,dp,'read')
except StopQA:checks.append('IO_CAP_DENY_BEFORE_READ')
else:raise AssertionError('CAP')
res=dict(status='PASS_PUBLIC_ORCHESTRATION',checks=checks,PID=os.getpid(),seconds=time.monotonic()-start,RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,real_body_reads=0,artificial_payload_opens=meter.payloadopens,meter=meter.used);(P/'orchestration_result.json').write_text(json.dumps(res,ensure_ascii=False,indent=2)+'\n');print(json.dumps(res),flush=True)
