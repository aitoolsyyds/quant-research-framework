"""Pinned source vs independent oracle using artificial sequences only."""
from pathlib import Path
import json,hashlib,sys,platform,subprocess,ctypes,math,importlib.util,csv
from fractions import Fraction
from datetime import datetime,timezone
from oracle import evaluate,exact,VERSION
H=Path(__file__).resolve().parent;BOARD=H.parents[2];ROOT=BOARD.parent
TECH=BOARD/'资料整理/全量因子指标目录_2026-12-01/technical'
PIN=TECH/'sources/pinned';CBASE=PIN/'ta_codegen/input'
STAGE5=BOARD/'中控/新中控接手_2026-12-01/阶段5总体中控验收_v1.json'
COMMIT='092329eef3c36a7d7894cede70d8c685e0673516'
ATOL=1e-12;RTOL=1e-12
def save(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,allow_nan=False)+'\n')
def bind(p):
 p=Path(p);return dict(path=str(p.resolve()),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
def clean_num(x):return None if x is None or not math.isfinite(x) else x
def main():
 checklog=[];details=[];fixtures=[];sources=[CBASE/k/(k+'.'+ext) for k in ['sma','rsi'] for ext in ['c','yaml']]
 sources += [PIN/'src/ta_common/ta_global.c',TECH/'lookback_default_closeout/source_dependencies/src/ta_common/ta_memory.h',TECH/'lookback_default_closeout/source_dependencies/include/ta_defs.h',TECH/'talib_catalog_all.json',BOARD/'研究推进_2026-12-01/A_指标数据映射/first_batch_support.json',STAGE5]
 before=[bind(p) for p in sources];save('inputs_before.json',before)
 acceptance=json.loads(STAGE5.read_text());assert acceptance['allowed_purposes']==['stage6_numeric_validation']
 cat=json.loads((TECH/'talib_catalog_all.json').read_text());cards=cat.get('functions',cat.get('records',[]));cards=[c for c in cards if c['id'] in ['TALIB::SMA','TALIB::RSI']]
 assert len(cards)==2
 for name,default in [('sma',30),('rsi',14)]:
  assert ('default: '+str(default)) in (CBASE/name/(name+'.yaml')).read_text()
 shim=H/'pinned_shim.c'
 shim.write_text('#include <stddef.h>\ntypedef int TA_RetCode;\n#define TA_SUCCESS 0\n#define TA_UNSTABLE(a,b) 0\n'+''.join('#include "'+str((CBASE/k/(k+'.c')).resolve())+'"\n' for k in ['sma','rsi']))
 libfile=H/'pinned_reference.dylib';command=['/usr/bin/clang','-O2','-fno-fast-math','-ffp-contract=off','-shared','-fPIC',str(shim),'-o',str(libfile)]
 cp=subprocess.run(command,capture_output=True,text=True);save('compile_receipt.json',dict(command=command,returncode=cp.returncode,stdout=cp.stdout,stderr=cp.stderr));cp.check_returncode()
 lib=ctypes.CDLL(str(libfile));ptr=ctypes.POINTER(ctypes.c_double)
 for kind in ['sma','rsi']:
  f=getattr(lib,kind);f.argtypes=[ctypes.c_int,ctypes.c_int,ptr,ctypes.c_int,ctypes.POINTER(ctypes.c_int),ctypes.POINTER(ctypes.c_int),ptr];f.restype=ctypes.c_int
  f=getattr(lib,kind+'_lookback');f.argtypes=[ctypes.c_int];f.restype=ctypes.c_int
 def raw(kind,values,period):
  n=len(values)
  if not n:return [],dict(begin=0,count=0)
  a=(ctypes.c_double*n)(*values);out=(ctypes.c_double*n)();beg=ctypes.c_int();count=ctypes.c_int()
  ret=getattr(lib,kind.lower())(0,n-1,a,period,ctypes.byref(beg),ctypes.byref(count),out);assert ret==0
  aligned=[None]*n
  for i in range(count.value):aligned[beg.value+i]=out[i]
  return aligned,dict(begin=beg.value,count=count.value)
 def segmented(kind,values,period,mask):
  result=[None]*len(values);start=0
  while start<len(values):
   if not mask[start] or values[start] is None or not math.isfinite(values[start]):start+=1;continue
   end=start
   while end<len(values) and mask[end] and values[end] is not None and math.isfinite(values[end]):end+=1
   part,_=raw(kind,values[start:end],period);result[start:end]=part;start=end
  return result
 def check(name,test):
  checklog.append(dict(name=name,passed=bool(test)))
  if not test:raise AssertionError(name)
 def case(name,kind,values,period=None,mask=None,frequency='artificial_input_bars'):
  p=period if period is not None else (30 if kind=='SMA' else 14);mask=[True]*len(values) if mask is None else mask
  expected=evaluate(kind,values,p,mask);actual=segmented(kind,values,p,mask);diffs=[]
  check(name+'_missing_positions',[(v is None) for v in actual]==[(v is None) for v in expected['values']])
  for a,b in zip(actual,expected['values']):
   if b is not None:diffs.append(abs(a-b));checklog_dummy=0;assert math.isclose(a,b,abs_tol=ATOL,rel_tol=RTOL),(name,a,b)
  check(name+'_finite_values',True)
  first=next((i for i,v in enumerate(actual) if v is not None),None)
  details.append(dict(case=name,kind=kind,period=p,input_frequency=frequency,window_units=frequency,rows=len(values),finite_values=len(diffs),first_output_index=first,max_abs_diff=max(diffs,default=0),status='PASS'))
  fixtures.append(dict(name=name,kind=kind,period=p,input_frequency=frequency,input_values=[clean_num(v) for v in values],invalid_input_indices=[i for i,v in enumerate(values) if v is None or not math.isfinite(v)],valid_mask=mask,oracle=expected,compiled_C_values=[clean_num(v) for v in actual],data_origin='ARTIFICIAL_ONLY'))
  return expected['values']
 check('native_SMA30_lookback29',lib.sma_lookback(30)==29)
 check('native_RSI14_lookback14',lib.rsi_lookback(14)==14)
 case('sma_default_trend','SMA',list(range(1,66)))
 case('sma_default_flat','SMA',[7.0]*65)
 case('sma_default_zero','SMA',[0.0]*65)
 case('sma_default_short','SMA',list(range(29)))
 case('sma_hand_period3','SMA',[1,2,3,4,5],3)
 case('sma_period1_boundary','SMA',[1,-2,0,4],1)
 case('rsi_default_up','RSI',list(range(60)))
 case('rsi_default_down','RSI',list(range(60,0,-1)))
 case('rsi_default_flat','RSI',[10.0]*60)
 case('rsi_default_zero','RSI',[0.0]*60)
 case('rsi_default_ties','RSI',[100,100,102,101,101,103]*10)
 case('rsi_default_small_quote','RSI',[i*1e-18 for i in range(60)])
 case('rsi_default_short','RSI',list(range(14)))
 case('rsi_hand_period3','RSI',[10,12,11,14,14,13,15],3)
 case('rsi_period2_boundary','RSI',[1,3,2,2,4],2)
 for kind,p in [('SMA',30),('RSI',14)]:
  x=[100.0+(i%9) for i in range(85)];x[35]=float('nan')
  case(kind+'_gap_reset',kind,x)
  x=[100.0+(i%7) for i in range(80)];x[2]=None;x[40]=float('inf')
  case(kind+'_leading_and_inf_reset',kind,x)
  x=[100+(i%5) for i in range(80)];mask=[True]*80;mask[32]=False
  case(kind+'_incomplete_bar_reset',kind,x,mask=mask)
  a=[100+i for i in range(p-2)];b=[10+i for i in range(p+5)]
  av=case(kind+'_group_A',kind,a);bv=case(kind+'_group_B',kind,b)
  check(kind+'_group_A_does_not_seed_B',all(v is None for v in bv[:p-1 if kind=='SMA' else p]))
  prefix=evaluate(kind,b)['values'];appended=evaluate(kind,b+[6,8,10,8,9])['values']
  check(kind+'_future_append_prefix_unchanged',prefix==appended[:len(prefix)])
 # Hand computations use exact integer/fraction arithmetic.
 check('hand_SMA3',[float(v) if v is not None else None for v in exact('SMA',[1,2,3,4,5],3)[0]]==[None,None,2.0,3.0,4.0])
 rs=exact('RSI',[10,12,11,14,14,13,15],3)[0]
 check('hand_RSI3_seed_and_two_steps',rs[3:]==[Fraction(250,3),Fraction(250,3),Fraction(2000,33),Fraction(235,3)])
 save('hand_examples.json',dict(origin='ARTIFICIAL',SMA30=dict(input='1..30',sum=465,n=30,value='15.5',zero_based_first=29),RSI3=dict(input=[10,12,11,14,14,13,15],seed_gain='5/3',seed_loss='1/3',seed_RSI='250/3',tie_RSI='250/3',next_loss_RSI='2000/33',next_gain_RSI='235/3',note='period3 explicit handfixture, not default14'),RSI14=dict(seed='14 changes require15 continuous closes',flat=50,all_gains=100,all_losses=0)))
 # Artificial grouped periods only; not an exchange calendar/availability proof.
 recompute=[]
 for frequency,width,pat in [('weekly',5,[0,3,-1,4,1]),('monthly',4,[0,2,-1,1])]:
  groups=[[100+(g%7-3)*2+g/10+pat[d] for d in range(width)] for g in range(35)]
  daily=[v for group in groups for v in group];ends=[group[-1] for group in groups]
  recomputed=case(frequency+'_rsi14_recomputed','RSI',ends,frequency=frequency+'_bars')
  case(frequency+'_sma30_recomputed','SMA',ends,frequency=frequency+'_bars')
  daily_rsi=evaluate('RSI',daily)['values'];averaged=[]
  for i in range(35):
   q=[v for v in daily_rsi[i*width:(i+1)*width] if v is not None];averaged.append(sum(q)/len(q) if q else None)
  differences=[dict(period=i,recomputed=recomputed[i],mean_daily_RSI=averaged[i]) for i in range(14,35) if recomputed[i] is not None and averaged[i] is not None and abs(recomputed[i]-averaged[i])>1e-6]
  check(frequency+'_recomputed_not_daily_average',len(differences)>0)
  recompute.append(dict(frequency=frequency,period_units=frequency+'_bars',daily_points_per_synthetic_period=width,periods=35,artificial_period_closes=ends,first_difference=differences[0],not_real_calendar=True))
 save('frequency_recompute_examples.json',recompute)
 # Diagnose raw nonfinite source behavior, never normative valid-input output.
 invalid_diagnostics=[]
 for kind,p in [('SMA',30),('RSI',14)]:
  x=[float(i+1) for i in range(80)];x[35]=float('nan');out,meta=raw(kind,x,p)
  invalid_diagnostics.append(dict(kind=kind,input_nan_index=35,raw_after_nan=[('NaN' if v is not None and math.isnan(v) else v) for v in out[35:40]],source_metadata=meta,scope='observed rawprivateC nonfinite-input behavior only; contract undefined, project segments reset first'))
 save('raw_nonfinite_characterization.json',invalid_diagnostics)
 # Deliberately ill-conditioned positive finite data expose original SMA float drift.
 shock=[1e16]+[1.0]*60
 c,_=raw('SMA',shock,30);q=evaluate('SMA',shock)['values'];i=30
 check('SMA_dynamic_range_limitation_detected',not math.isclose(c[i],q[i],rel_tol=RTOL,abs_tol=ATOL))
 save('numeric_limitations.json',[dict(id='SMA_FLOAT_CANCELLATION',status='ISSUE_CONFIRMED_ARTIFICIAL_EXTREME_RANGE',input_origin='ARTIFICIAL',input_summary='[1e16] followed by60 ones; period30',position=i,exact_window_mean=q[i],pinned_C=c[i],abs_error=abs(c[i]-q[i]),implication='Pinned floatingrolling subtotal can retain loss afterlarge observation leaveswindow. Do not assert exactmean for illconditioned inputs; production integration must document numerical domain or separately approved precision/algorithm version. No silent tolerance inflation.',real_data_exposure='NOT_TESTED')])
 # Parameter validation on the independent public oracle, private C is not range validator.
 for kind,bad in [('RSI',1),('SMA',0),('RSI',True),('SMA',30.5)]:
  try:evaluate(kind,[1,2,3],bad)
  except ValueError:check(str(kind)+'_reject_'+str(bad),True)
  else:raise AssertionError('invalid parameter accepted')
 save('artificial_fixture_values.json',fixtures)
 save('numeric_checks.json',dict(status='PASS_REPRESENTATIVE_FINITE_CASES_WITH_DOCUMENTED_FLOAT_LIMIT',cases=details,checks=checklog,check_count=len(checklog),fixture_cases=len(details),finite_compared=sum(d['finite_values'] for d in details),max_abs_error=max(d['max_abs_diff'] for d in details),tolerance=dict(abs=ATOL,rel=RTOL),precision_limit_fixture='numeric_limitations.json',source_nonfinite_not_supported=True,real_data_values=0,stage7_or8_authorized=False))
 after=[bind(p) for p in sources];save('inputs_after.json',after);assert before==after
 save('environment.json',dict(python=sys.version,executable=sys.executable,platform=platform.platform(),talib_import=importlib.util.find_spec('talib') is not None,pinned_reference_library=bind(libfile),compiler=subprocess.run(['/usr/bin/clang','--version'],capture_output=True,text=True).stdout,command='PYTHONDONTWRITEBYTECODE=1 .venv-qlib/bin/python '+str(Path(__file__).resolve()),exit_code=0,at_utc=datetime.now(timezone.utc).isoformat(),production_implementation_imported=False))
 save('indicator_specs.json',dict(source_commit=COMMIT,oracle_version=VERSION,reference='exact pinned private C compiled withunstable0; notinstalled TA-Lib release',defaults={'TALIB::SMA':dict(period=30,min_period=1,max_period=100000,lookback=29,minimum_continuous_bars=30),'TALIB::RSI':dict(period=14,min_period=2,max_period=100000,lookback=14,minimum_continuous_bars=15,seed='simple mean14gains/losses',recurrence='Wilder smoothing',flat=50,one_sided_up=100,one_sided_down=0)},settings=dict(compatibility=0,compatibility_scope='pinned sma/rsi snippets have no compatibility branch; no MetaStock seed imported',unstable_period=0,auto_stabilization='OFF',no_fast_math=True,ffp_contract='off'),missing=dict(raw_C='nonfinite input behavior notpublic valid-input contract; recorded diagnostic only',project_policy='explicit gap-mask/nonfinite resets segment; rewarm30 closes SMA/15 RSI; no dropping gaps',negative_or_zero_finite='pure math oracle permits finite real input; price-domain positivity is a separate upstream data gate'),frequency='input bar count; weekly/monthly recompute selectedseries, not averageddaily indicators',library_consistency_not_PIT=True,actual_data_or_clock_validated=False))
 print(json.dumps(dict(status='PASS_REPRESENTATIVE_WITH_FLOAT_LIMIT',cases=len(details),checks=len(checklog),finite_values=sum(d['finite_values'] for d in details))))
if __name__=='__main__':main()
