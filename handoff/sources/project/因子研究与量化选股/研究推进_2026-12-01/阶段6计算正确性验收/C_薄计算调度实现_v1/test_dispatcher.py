"""Artificial reader + actual Stage5 guard + reused old math vs frozenC/Fraction."""
from pathlib import Path
from datetime import date,datetime,timedelta,timezone
from dataclasses import replace
import ctypes,hashlib,importlib.util,json,math,sys
import pyarrow.parquet as pq
import pyarrow.dataset as ds
from dispatcher import Calculator,Request,Decision,ArtificialInput,ContractError,checked,load_stage5_reader
D=Path(__file__).resolve().parent;C=json.loads((D/'binding_contract.json').read_text());checks=[];denials=[];data_attempts=[]
def forbidden(*args,**kwargs):data_attempts.append(str(args[:1]));raise AssertionError('NO_PARQUET_OR_DATASET_READ_IN_ARTIFICIAL_TASK')
# All actual parquet/dataset access prohibited, including accidental source calls via old module imports.
pq.read_table=forbidden;pq.ParquetFile=forbidden;ds.dataset=forbidden
reader=load_stage5_reader();calc=Calculator(reader)
ref=C['reference'];lib=ctypes.CDLL(str(checked(ref['library'])));ptr=ctypes.POINTER(ctypes.c_double);lib.rsi.argtypes=[ctypes.c_int,ctypes.c_int,ptr,ctypes.c_int,ctypes.POINTER(ctypes.c_int),ctypes.POINTER(ctypes.c_int),ptr];lib.rsi.restype=ctypes.c_int
spec=importlib.util.spec_from_file_location('B_signed_fraction_oracle',checked(ref['oracle']));oracle=importlib.util.module_from_spec(spec);spec.loader.exec_module(oracle)
def reference(values):
 n=len(values);arr=(ctypes.c_double*n)(*values);out=(ctypes.c_double*n)();begin=ctypes.c_int();count=ctypes.c_int();ret=lib.rsi(0,n-1,arr,14,ctypes.byref(begin),ctypes.byref(count),out);assert ret==0
 values=[None]*n
 for i in range(count.value):values[begin.value+i]=out[i]
 return values
cases={'up':[100+i for i in range(64)],'down':[200-i for i in range(64)],'flat':[100.0]*64,'ties':[100,100,102,101,101,103]*10,'smallquote':[(i+1)*1e-18 for i in range(64)],'mixed':[100+(i%7)*2-(i%3) for i in range(64)],'short':[100+i for i in range(14)]}
compared=0;max_error=0.0
for name,values in cases.items():
 old=calc.kernel(values,period=14);c=reference(values);q=oracle.evaluate('RSI',values,14)['values']
 for i,(actual,b,e) in enumerate(zip(old,c,q)):
  if e is None:assert math.isnan(actual) and b is None
  else:
   assert math.isclose(actual,b,rel_tol=1e-12,abs_tol=1e-12) and math.isclose(actual,e,rel_tol=1e-12,abs_tol=1e-12),(name,i,actual,b,e)
   compared+=1;max_error=max(max_error,abs(actual-e),abs(actual-b))
 checks.append('old RSI14 matches signed C + independentFraction:'+name)
# Native artificialclass never asserted a real listed security.
sid='SHARADAR:999900001';snapshot='ARTIFICIAL_RSI_FIXTURE';days=[];day=date(2020,1,1)
while len(days)<64:
 if day.weekday()<5:days.append(day.isoformat())
 day+=timedelta(days=1)
clock=lambda d:(datetime.fromisoformat(d)+timedelta(days=1,hours=21)).replace(tzinfo=timezone.utc).isoformat()
values=cases['mixed'];rows=tuple({'period_id':d,'security_id':sid,'permaticker':999900001,'close':float(v),'assumed_available_at':clock(d),'field_issue_mask':0,'snapshot_id':snapshot} for d,v in zip(days,values))
src=ArtificialInput(rows,tuple(days),snapshot,'ARTIFICIAL_NEXT_SESSION_MODEL_NOT_MARKET_CALENDAR',calendar_closes=tuple(d+'T21:00:00+00:00' for d in days),approved_availability=tuple(clock(d) for d in days))
req=Request('TALIB::RSI',C['source_version'],C['project_version'],C['parameters'],'inReal',('stocks.close',),sid,snapshot,tuple(Decision(d,d,clock(d))for d in days))
actual=calc.calculate(req,artificial_input=src,chunk_rows=64);metrics_whole=dict(calc.metrics)
assert len(actual)==64 and all(x['stage5_guard_code']=='ALLOW_SCOPED_STAGE6_NUMERIC_VALIDATION_ONLY' for x in actual)
assert all(x['value_status']=='WARMUP_INITIAL' and x['raw_value']is None for x in actual[:14])
expected=reference(values)
for row,value in zip(actual,expected):
 if value is None:assert row['raw_value']is None
 else:assert math.isclose(row['raw_value'],value,rel_tol=1e-12,abs_tol=1e-12)
assert all(x['score']is None and x['direction']is None and x['oriented_value']is None for x in actual)
checks.append('actualStage5guard legal/artificialRSI outputs + warmup retained + no automatic score')
for chunk in [1,7,13,15,31]:
 out=calc.calculate(req,artificial_input=src,chunk_rows=chunk);assert out==actual
 checks.append('whole vs transport chunk identical:'+str(chunk))
# A boundedprefix replay strategy must not silently reset at chunk/gap boundaries.
missing=replace(src,rows=tuple(r for i,r in enumerate(rows) if i!=20));o=calc.calculate(req,artificial_input=missing,chunk_rows=7)
assert all(o[i]['raw_value']==actual[i]['raw_value'] for i in range(20))
assert all(x['raw_value']is None and x['value_status']=='MISSING_REQUIRED_BAR_NO_RESET' for x in o[20:]);checks.append('missingbar preserves all64keys and no automatic reset')
assert calc.calculate(req,artificial_input=missing,chunk_rows=64)==o;checks.append('gap/warmup statuses androws whole vschunk identical')
for token in [None,float('nan'),float('inf'),True]:
 badrows=list(rows);badrows[20]=dict(rows[20],close=token);o=calc.calculate(req,artificial_input=replace(src,rows=tuple(badrows)),chunk_rows=15)
 assert len(o)==64 and all(x['raw_value']is None and x['value_status']=='INVALID_REQUIRED_BAR_NO_RESET' for x in o[20:]);checks.append('badbar invalidates dependentprefix noreset:'+str(token))
future=list(rows);future[30]=dict(rows[30],assumed_available_at='2099-01-01T00:00:00Z');o=calc.calculate(req,artificial_input=replace(src,rows=tuple(future)))
assert o[29]['raw_value']==actual[29]['raw_value'] and o[30]['value_status']=='INPUT_NOT_YET_AVAILABLE' and o[30]['raw_value']is None;checks.append('futureinput cannot carryvalidraw;earlier unaffected')
def reject(name,fn):
 try:fn()
 except (ValueError,AssertionError) as e:denials.append({'name':name,'error_type':type(e).__name__,'message':str(e)});return
 raise AssertionError(name+' unexpectedly allowed')
reject('real guard held source',lambda:calc.calculate(replace(req,source_id='OSAP:2026.10:DolVol'),artificial_input=src))
reject('real guard unknown role',lambda:calc.calculate(replace(req,role='future_target'),artificial_input=src))
reject('actualStage5guard wrongfieldrole',lambda:calc.calculate(replace(req,fields=('stocks.closeunadj',)),artificial_input=src))
reject('SMA notbound,knownnumericlimit notsilentlyexecuted',lambda:calc.calculate(replace(req,source_id='TALIB::SMA'),artificial_input=src))
reject('wrong sourceversion',lambda:calc.calculate(replace(req,source_version='notpinned'),artificial_input=src))
reject('wrong projectversion',lambda:calc.calculate(replace(req,project_version='wrong'),artificial_input=src))
reject('wrong params',lambda:calc.calculate(replace(req,parameters=dict(req.parameters,timeperiod=15)),artificial_input=src))
reject('floatperiod parameter',lambda:calc.calculate(replace(req,parameters=dict(req.parameters,timeperiod=14.0)),artificial_input=src))
reject('no realdata scope',lambda:calc.calculate(req))
reject('wrong unit',lambda:calc.calculate(req,artificial_input=replace(src,unit='USD/event-date share')))
reject('wrong snapshot',lambda:calc.calculate(replace(req,snapshot_id='OTHER'),artificial_input=src))
reject('weekly recomputation notbound',lambda:calc.calculate(replace(req,input_frequency='weekly'),artificial_input=src))
reject('wrong output component neverflatten',lambda:calc.calculate(replace(req,components=('macd','signal','hist')),artificial_input=src))
reject('noncanonical native unicode',lambda:calc.calculate(replace(req,security_id='SHARADAR:99990000١'),artificial_input=src))
reject('wrongclass actual row',lambda:calc.calculate(req,artificial_input=replace(src,rows=(dict(rows[0],permaticker=999900002),*rows[1:]))))
for name,col in [('label','label'),('forward_return','forward_return'),('unknownalias','innocent_future_value')]:
 reject('positivewhitelist:'+name,lambda col=col:calc.calculate(req,artificial_input=replace(src,rows=(dict(rows[0],**{col:1}),*rows[1:]))))
reject('noncanonical month',lambda:calc.calculate(replace(req,score_frequency='monthly',decisions=(Decision('202013',days[0],clock(days[0])),)),artificial_input=src))
reject('naive signal',lambda:calc.calculate(replace(req,decisions=(Decision(days[-1],days[-1],'2020-04-01T00:00:00'),)),artificial_input=src))
reject('duplicate request keys',lambda:calc.calculate(replace(req,decisions=(req.decisions[0],req.decisions[0])),artificial_input=src))
reject('infinite replay resource limit',lambda:calc.calculate(req,artificial_input=replace(src,rows=tuple(rows)*40)))
# Monthly/weekly are explicit sampling of the same daily RSI,not recomputation onaggregatedbars.
endjan=max(d for d in days if d.startswith('2020-01'));sample=calc.calculate(replace(req,score_frequency='monthly',decisions=(Decision('202001',endjan,'2020-02-03T21:00:01Z'),)),artificial_input=src)
idx=days.index(endjan);assert sample[0]['raw_value']==actual[idx]['raw_value'];checks.append('monthly sampling distinctperiod and delayedclock,not monthlybar RSI')
# Regression:fake earlieravailability cannotmake futurebar usable.
misdated=replace(src,rows=tuple(dict(row,assumed_available_at='2019-12-31T21:00:00Z') for row in rows))
early=replace(req,decisions=(Decision(days[-1],days[-1],'2020-01-01T21:00:00Z'),))
rfix=calc.calculate(early,artificial_input=misdated);assert rfix[0]['raw_value']is None and rfix[0]['value_status']=='INPUT_NOT_YET_AVAILABLE';checks.append('clock regression fixed:bar observation/model cannot be earlyfaked')
wrong=calc.calculate(req,artificial_input=misdated);assert all(row['raw_value']is None for row in wrong);checks.append('rowclock mustequal declaredfixturemodel')
reject('calendarclose forged before bar date',lambda:calc.calculate(req,artificial_input=replace(src,calendar_closes=tuple('2019-12-31T21:00:00Z' for _ in days))))
assert not data_attempts
(D/'artificial_outputs.json').write_text(json.dumps(actual,ensure_ascii=False,indent=2,allow_nan=False)+'\n')
r={'status':'PASS_ARTIFICIAL_DISPATCHER_AND_REAL_GUARD_ONLY','checks':checks,'denials':denials,'mathematical_finite_outputs_compared_C_and_Fraction':compared,'max_abs_error':max_error,'abs_rel_tolerance':1e-12,'old_kernel_reused_unchanged':True,'missing_reset_adopted':False,'actualStage5guard_used':True,'mocked_guard':False,'paid_read_attempts':data_attempts,'raw_data_reads':0,'real_security_factors':0,'metrics_whole':metrics_whole,'model_factors_IC_labels_backtests':0,'single_output_binding':'RSI only;unboundmulticomponent rejected explicitly','environment':{'python':sys.version,'numpy':__import__('numpy').__version__},'not_proved':['real paiddataadapter','full533 mathbindings','nonfinite sourceC semantics','gapreset proposal acceptance','efficacy or stage7/8']}
(D/'test_result.json').write_text(json.dumps(r,ensure_ascii=False,indent=2,allow_nan=False)+'\n');print(json.dumps({'status':r['status'],'checks':len(checks),'denials':len(denials),'finite_outputs':compared,'paidreads':len(data_attempts)}))
