from pathlib import Path
import json,copy,hashlib,sys,os,time,resource,importlib.util
import pyarrow as pa,pyarrow.parquet as pq
from boundary import load,meter_class,authority_check
from compare_engine import run_comparison,ExpectedBetaIndex,decode
P=Path(__file__).resolve().parent;start=time.monotonic();F=P/'artificial_reader_final';F.mkdir(exist_ok=False);checks=[]
ref=json.loads((P/'dependencies.json').read_text());rt=load(ref['runtime'],'_fixture_runtime');pure=load(ref['pure_comparator'],'_fixture_pure');typed=load(ref['typed_helper'],'_fixture_typed');M=meter_class(rt)
def put(p,x):p.write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
def pin(p):return dict(path=str(p.resolve()),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
months=[f'{2015+i//12:04}-{i%12+1:02}'for i in range(72)];clock='2021-01-04T21:00:00+00:00';sid='OSAP:2026.10:BetaTailRisk';version='ARTIFICIAL_READER_SCHEMA_ONLY';white=[];actual={}
for i,m in enumerate(months):
 tail=dict(month=m,status='FINITE_DECIMAL_MATHEMATICAL_TAIL',population_rows=22,population_classes=22,valid_rows=22,held_rows=0,reason_counts={'VALID:VALID_PRICEINDEX_RETURN':22},reference_assumed_at=clock,latest_valid_assumed_at=clock,actual_available_at=None,actual_published_at=None,locator_partitions=[dict(key='ARTIFICIAL',bucket=0,month=m,row_group=i,rows=22)],value='0.125',cutoff=-.25,n=3)
 p=F/('tail_'+m+'.json');put(p,tail);white.append(dict(domain='C_FROZEN_TAIL',**pin(p)));actual[m]=dict(tail,definition_version=version)
for i in range(6):
 labels=months[i*12:(i+1)*12];p=F/('Dtailblock'+str(i)+'.json');put(p,{m:actual[m]for m in labels});white.append(dict(domain='D_TAIL_BLOCK',key='block'+str(i),months=labels,rows=22*12,**pin(p)))
details=[]
for native,value,labels in [(1,0.,months),(2,None,months[-1:])]:
 row=dict(permaticker=native,source_id=sid,definition_version=version,month='2020-12',decision_at=clock,value=value,status='FINITE_EXACT_ONE_REGRESSOR_WITH_INTERCEPT'if value is not None else'NATIVE_LT72_VALID_PAIRS',window_observed_rows=len(labels),pairs=len(labels),window_details=[dict(month=m,y_state='VALID',y_reason='VALID_CONSECUTIVE_MONTH_LAST_OBSERVED_PRICEINDEX_RETURN',x_state='VALID',x_reason='FINITE_DECIMAL_MATHEMATICAL_TAIL',locator=dict(bucket=0,file_ordinal=i))for i,m in enumerate(labels)],latest_required_assumed_at=clock,actual_available_at=None,actual_published_at=None)
 if value is not None:row.update(exact_beta='0',intercept=0.)
 details.append(row)
p=F/'C_Beta_all_targets.json';put(p,details);white.append(dict(domain='C_FROZEN_BETA',**pin(p)));p=F/'Ddetails.json';put(p,details);white.append(dict(domain='D_BETA_DETAILS',key='beta0',rows=2,**pin(p)))
rows=[{k:(r['value']if k=='raw_value'else r[k])for k in typed.expected_schema().names}for r in details];table=pa.Table.from_pylist(rows,schema=typed.expected_schema());p=F/'Dtyped.parquet';pq.write_table(table,p);white.append(dict(domain='D_BETA_TYPED',key='beta0',rows=2,**pin(p)))
cfg=dict(tail_months=72,targets=2,window_details=73,candidate_rows=1584,Beta_parts=1,RSS=1073741824,active=268435456,decision=clock,source_id=sid,project_version=version,target_month='2020-12');caps=dict(payload=10485760,control=16777216,checkpoint=10485760,combined=37748736);root=F/'run';root.mkdir();m=M(caps,root,[q['path']for q in white],F/'unused');m.output_storage_cap=10485760;old=F/'forbidden_old_source';old.mkdir();(old/'unknown.json').write_text('{}');m.set_boundaries([old],[]);sys.addaudithook(m.audit)
try:Path(white[0]['path']).read_bytes()
except rt.StopQA as e:assert str(e)=='PAYLOAD_BEFORE_GUARD';checks.append('PRE_GUARD_ZERO_PAYLOAD')
else:raise AssertionError('GATE')
assert m.payloadopens=={}
try:(old/'unknown.json').read_bytes()
except rt.StopQA as e:assert str(e)=='UNAPPROVED_RESULT_OR_OLD_SOURCE_PATH';checks.append('OLD_SOURCE_AND_UNAPPROVED_RESULT_REJECT')
else:raise AssertionError('OLD_SOURCE')
m.authorized=True;result=run_comparison(dict(files=white),root,m,cfg,pure,typed,rt.read_pin,rt.put);assert result['status']=='PASS_FULL_FIXED_COMPARISON'and result['tail_months']==72 and result['Beta_keys']==2 and result['window_details']==73 and result['differences']['records']==0;checks.append('ARTIFICIAL_END_TO_END_ALL_TAIL_TYPED_DETAILS_WINDOW_CLOCKS')
reads=[e['path']for e in m.events if e['domain']=='payload'and e['operation']=='read'];C={q['path']for q in white if q['domain'].startswith('C_')};assert set(reads[:len(C)])==C;checks.append('ALL_EXPECTED_PAYLOAD_HASH_DECODE_BEFORE_FIRST_PRODUCER_OPEN')
assert set(m.payloadopens)=={q['path']for q in white}and all(v==1 for v in m.payloadopens.values());checks.append('EXACT_ONE_OPEN_ALL82_PAYLOADS')
try:Path(white[0]['path']).read_bytes()
except rt.StopQA as e:assert str(e)=='D_PAYLOAD_REOPEN';checks.append('SECOND_DISKOPEN_REJECTED')
else:raise AssertionError('REOPEN')
rt.put(root/'artificial_result.json',result,m);end=rt.finish_report(root,m);good_used=m.used.copy();m.active=False
# Actual reader SHA rejection, not merely a synthetic exception string.
r2=F/'wrong_hash';r2.mkdir();n=M(caps,r2,[white[0]['path']],F/'unused');n.set_boundaries([],[]);n.authorized=True;sys.addaudithook(n.audit)
try:rt.read_pin(dict(white[0],sha256='0'*64))
except rt.StopQA as e:assert 'PIN_MISMATCH'in str(e);checks.append('WRONG_HASH_ACTUAL_ONE_OPEN_REJECT')
else:raise AssertionError('HASH')
assert n.payloadopens[white[0]['path']]==1;n.active=False
r3=F/'tiny_budget';r3.mkdir();n=M(dict(payload=0,control=100000,checkpoint=100000,combined=200000),r3,[white[0]['path']],F/'unused');n.set_boundaries([],[]);n.authorized=True;sys.addaudithook(n.audit)
try:rt.read_pin(white[0])
except rt.StopQA as e:assert 'IO_CAP_BEFORE_read'in str(e);checks.append('PAYLOAD_CAP_REJECT_BEFORE_DISKREAD')
else:raise AssertionError('CAP')
assert n.payloadopens=={};n.active=False
for status in ['ACCEPT_COMPARISON_PLAN_AND_PUBLIC_SCHEMA_WAIT_EXECUTABLE_READER','CONTROLLER_AUTHORIZE_C_BETA_INDEPENDENT_ANSWERS_V4']:
 try:authority_check(dict(status=status),{}, {},'')
 except ValueError:checks.append('OLD_OR_PLAN_RECEIPT_NOT_AUTHORITY')
 else:raise AssertionError('AUTHORITY')
for text in ['[{"permaticker":1,"window_details":[]},]','[{"permaticker":1,"permaticker":1,"window_details":[]}]']:
 try:ExpectedBetaIndex(text.encode(),dict(cfg,targets=1,window_details=0))
 except ValueError:checks.append('STRICT_EXPECTED_JSON_ARRAY_REJECT')
 else:raise AssertionError('JSON')
try:decode(b'{"value":NaN}')
except ValueError:checks.append('NONFINITE_JSON_TOKEN_REJECT')
else:raise AssertionError('NAN')
try:ExpectedBetaIndex(json.dumps(details).encode(),dict(cfg,active=1))
except RuntimeError:checks.append('ACTIVE_BUDGET_ACTUAL_INDEX_REJECT')
else:raise AssertionError('ACTIVE')
# Actual float32 decode follows same engine route, with separate syntheticrun only.
bad=F/'Dtyped_float32.parquet';pq.write_table(table.set_column(1,'raw_value',table['raw_value'].cast(pa.float32())),bad);w2=[dict(q,**pin(bad))if q['domain']=='D_BETA_TYPED'else q for q in white];r4=F/'bad_typed_run';r4.mkdir();n=M(caps,r4,[q['path']for q in w2],F/'unused');n.set_boundaries([],[]);n.authorized=True;sys.addaudithook(n.audit)
try:run_comparison(dict(files=w2),r4,n,cfg,pure,typed,rt.read_pin,rt.put)
except ValueError as e:assert str(e)=='EXACT_TYPED_SCHEMA_NO_COERCION';checks.append('FLOAT32_ACTUAL_SAMEBUFFER_WORKFLOW_REJECT')
else:raise AssertionError('FLOAT32')
n.active=False
out=dict(status='PASS_PUBLIC_COMPARE_READER',PID=os.getpid(),seconds=time.monotonic()-start,RSS_highwater=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,checks=checks,count=len(checks),actual_artificial_payloads=82,artificial_good_run_IO=good_used,real_comparison_body_reads=0,original_source_reads=0,own_real_answer_body_reads=0,limitation='Onlyartificialschema/readergatecases, not real430comparison')
put(P/'public_reader_result.json',out);print(json.dumps(out),flush=True)
