"""Pinned C kernel,independent Decimal seeds/steps,and real multi-frequency checks."""
import ctypes,hashlib,importlib.util,json,subprocess,sys
from decimal import Decimal,localcontext
from pathlib import Path
sys.dont_write_bytecode=True
import numpy as np
import pandas as pd
from calculator import wilder_rsi,calculate_rsi,SOURCE_COMMIT,VERSION

OUT=Path(__file__).resolve().parent
ROOT=OUT.parents[3]
FREQ=OUT.parent/'frequency_v1'
TECH=ROOT/'因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical'
CFILE=TECH/'sources/pinned/ta_codegen/input/rsi/rsi.c'
CAL=ROOT/'因子研究与量化选股/研究数据/纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz'
CARD=ROOT/'因子研究与量化选股/研究推进_2026-12-01/A_指标数据映射/first_batch_support.json'
checks={}
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def put(n,x):(OUT/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n')
def check(name,test):assert bool(test),name;checks[name]='PASS'
def expect_error(name,call):
 try:call()
 except ValueError:checks[name]='PASS';return
 raise AssertionError(name)
def decimal_trace(values):
 with localcontext() as ctx:
  ctx.prec=50
  x=[Decimal(str(v)) for v in values];ups=[];downs=[]
  for a,b in zip(x,x[1:]):
   delta=b-a;ups.append(max(delta,Decimal(0)));downs.append(max(-delta,Decimal(0)))
  g=sum(ups[:14])/14;l=sum(downs[:14])/14
  result=[]
  for i in range(14,len(x)):
   if i>14:g=(13*g+ups[i-1])/14;l=(13*l+downs[i-1])/14
   total=g+l;value=100*g/total if total else Decimal(50)
   result.append({'zero_based_index':i,'average_gain':str(g),'average_loss':str(l),'rsi':str(value)})
  return result

def main():
 frozen={str(p):sha(p) for p in OUT.parent.iterdir() if p.is_file()}
 frozen.update({str(p):sha(p) for p in FREQ.iterdir() if p.is_file()})
 put('frozen_input_bindings.json',frozen)
 card=next(x for x in json.loads(CARD.read_text())['rows'] if x['source_id']=='TALIB::RSI')
 check('A_card_pinned_commit',card['source_version']==SOURCE_COMMIT)
 check('environment_no_talib_install',importlib.util.find_spec('talib') is None)
 ctext='#include <stddef.h>\ntypedef int TA_RetCode;\n#define TA_SUCCESS 0\n#define TA_UNSTABLE(a,b) 0\n#include "'+str(CFILE)+'"\n'
 shim=OUT/'pinned_rsi_shim.c';shim.write_text(ctext)
 libfile=OUT/'pinned_rsi_check.dylib'
 compile_command=['/usr/bin/cc','-O2','-shared','-fPIC',str(shim),'-o',str(libfile)]
 subprocess.run(compile_command,check=True,capture_output=True,text=True)
 lib=ctypes.CDLL(str(libfile));pointer=ctypes.POINTER(ctypes.c_double)
 lib.rsi.argtypes=[ctypes.c_int,ctypes.c_int,pointer,ctypes.c_int,ctypes.POINTER(ctypes.c_int),ctypes.POINTER(ctypes.c_int),pointer]
 lib.rsi.restype=ctypes.c_int;lib.rsi_lookback.argtypes=[ctypes.c_int];lib.rsi_lookback.restype=ctypes.c_int
 check('fixed_C_lookback14',lib.rsi_lookback(14)==14)
 def native(values):
  x=np.ascontiguousarray(values,dtype=np.float64);out=np.empty(len(x),dtype=np.float64);beg=ctypes.c_int();count=ctypes.c_int()
  rc=lib.rsi(0,len(x)-1,x.ctypes.data_as(pointer),14,ctypes.byref(beg),ctypes.byref(count),out.ctypes.data_as(pointer))
  assert rc==0
  aligned=np.full(len(x),np.nan)
  aligned[beg.value:beg.value+count.value]=out[:count.value]
  return aligned
 cal=pd.read_csv(CAL).rename(columns={'close':'close_at'});cal.session_date=pd.to_datetime(cal.session_date);cal.close_at=pd.to_datetime(cal.close_at,utc=True)
 allvalues=[];native_counts={};first_outputs=[];real_hand=[];source_bars={}
 for freq in ['daily','weekly','monthly']:
  bars=pd.read_parquet(FREQ/f'{freq}_bars.parquet');source_bars[freq]=bars
  values=calculate_rsi(bars,cal,freq,scoring_at='2026-12-01T21:00:00Z')
  allvalues.append(values);maxdiff=0.;compared=0;segments=0
  for (sid,segment),run in values.loc[values.segment_id.notna()].groupby(['security_id','segment_id'],sort=False):
   expected=native(run.input_close.to_numpy());actual=run.raw_rsi.to_numpy()
   check(f'C_{freq}_{sid}_{segment}',np.allclose(expected,actual,rtol=1e-13,atol=1e-12,equal_nan=True))
   finite=np.isfinite(expected);compared+=int(finite.sum());segments+=1
   if finite.any():maxdiff=max(maxdiff,float(np.max(np.abs(expected[finite]-actual[finite]))))
   if len(run)>=15:
    first=run.loc[run.raw_rsi.notna()].iloc[0]
    check(f'seed_position_{freq}_{sid}_{segment}',first.continuous_valid_bars==15 and run.raw_rsi.iloc[:14].isna().all())
    first_outputs.append({'frequency':freq,'security_id':sid,'segment_id':int(segment),'first_period':first.input_period_id,
     'first_rsi':float(first.raw_rsi),'consecutive_bars':15,'segment_zero_based_position':14,'frequency_row_position_in_security':int(values.loc[values.security_id.eq(sid)].index.get_indexer([first.name])[0]),'seed_start_period':run.input_period_id.iloc[0],'available_at':str(first.indicator_available_at)})
  native_counts[freq]={'rows':len(values),'numeric_values':compared,'segments':segments,'max_abs_diff':maxdiff}
  check(freq+'_no_score_or_future_fields',not any(('score'==x or 'direction'==x or 'return' in x or 'future' in x) for x in values.columns))
  check(freq+'_availability_gate',values.usable_at_scoring.equals(values.raw_rsi.notna() & values.indicator_available_at.notna() & values.indicator_available_at.le(pd.Timestamp('2026-12-01T21:00:00Z'))))
  check(freq+'_unavailable_values_not_numeric',values.loc[values.missing_reason.str.startswith(('BAR_','MISSING_','INVALID_')),'raw_rsi'].isna().all())
  # Three real securities x all three frequencies,15-bar seed and next three recursive steps.
  for ticker in ['AAPL','MSFT','GOOG']:
   valid=values.loc[values.ticker.eq(ticker)&values.segment_id.notna()]
   run=next(g for _,g in valid.groupby('segment_id') if len(g)>=18).iloc[:18]
   trace=decimal_trace(run.input_close.tolist())
   for x in trace:check(f'decimal_{freq}_{ticker}_{x["zero_based_index"]}',np.isclose(float(x['rsi']),run.raw_rsi.iloc[x['zero_based_index']],rtol=1e-12,atol=1e-10))
   real_hand.append({'frequency':freq,'ticker':ticker,'periods':run.input_period_id.tolist(),'input_close':[str(x) for x in run.input_close],
       'seed_and_recursive_steps':trace,'source':'REAL_BARS'})
  # All previously emitted values and reasons stay stable when future bars are appended.
  prefix=bars.loc[bars.period_end.le(pd.Timestamp('2020-08-28'))]
  before=calculate_rsi(prefix,cal,freq,scoring_at='2026-12-01T21:00:00Z')
  matched=values.merge(before[['security_id','input_period_id']],on=['security_id','input_period_id'],validate='one_to_one')
  cols=['security_id','input_period_id','raw_rsi','missing_reason','continuous_valid_bars','indicator_available_at']
  check(freq+'_future_append_stable',before[cols].reset_index(drop=True).equals(matched[cols].reset_index(drop=True)))
 result=pd.concat(allvalues,ignore_index=True);result.to_parquet(OUT/'indicator_values.parquet',index=False)
 put('first_output_positions.json',first_outputs);put('hand_seed_and_recursion.json',real_hand)
 # Explicit fixtures are separate from real multi-stock output.
 fixtures={'constant':[10.]*30,'up':list(range(1,31)),'down':list(range(30,0,-1)),
  'ties':[10,10,11,11,9,9,12,12,10,10]*3,'tiny_unit':[1e-15*(10+i%3) for i in range(30)]}
 fixture_results={}
 for name,x in fixtures.items():
  y=wilder_rsi(x);check('fixture_C_'+name,np.allclose(y,native(x),rtol=1e-13,atol=1e-12,equal_nan=True))
  fixture_results[name]={'kind':'EXPLICIT_SYNTHETIC_KERNEL_FIXTURE','values':x,'rsi':[None if np.isnan(v) else float(v) for v in y]}
 check('flat50',np.all(wilder_rsi(fixtures['constant'])[14:]==50))
 check('up100',np.all(wilder_rsi(fixtures['up'])[14:]==100))
 check('down0',np.all(wilder_rsi(fixtures['down'])[14:]==0))
 check('minimum15',np.isnan(wilder_rsi([10.]*14)).all() and wilder_rsi([10.]*15)[14]==50)
 expect_error('pure_rejects_nan',lambda:wilder_rsi([10.,np.nan]*10))
 expect_error('fixed_period_only',lambda:wilder_rsi([10.]*30,7))
 # True calendar hole test:remove one real daily bar;do not compress dates across it.
 actual=source_bars['daily'].loc[source_bars['daily'].ticker.eq('MSFT')&source_bars['daily'].period_end.between('2020-01-02','2020-04-30')].copy()
 removed_date=actual.period_end.sort_values().iloc[25];perturbed=actual.loc[actual.period_end.ne(removed_date)]
 gap=calculate_rsi(perturbed,cal,'daily');gap['test_input_kind']='REAL_DAILY_BAR_REMOVED_FOR_GAP_TEST'
 hole=gap.loc[gap.input_period_end.eq(removed_date)]
 check('absent_bar_explicit_and_missing',len(hole)==1 and hole.missing_reason.iloc[0]=='MISSING_BAR' and hole.raw_rsi.isna().all())
 after=gap.loc[gap.input_period_end.gt(removed_date)].reset_index(drop=True)
 check('gap_requires15_new_bars',after.raw_rsi.iloc[:14].isna().all() and after.raw_rsi.iloc[14:].notna().all() and after.continuous_valid_bars.iloc[14]==15)
 fresh=wilder_rsi(after.input_close.to_numpy())
 check('gap_reset_equals_fresh_segment',np.allclose(after.raw_rsi.to_numpy(),fresh,equal_nan=True,atol=1e-12))
 gap.to_parquet(OUT/'fixture_gap_values.parquet',index=False)
 for typ in ['INCOMPLETE','INVALID']:
  bad=actual.copy();idx=bad.sort_values('period_end').index[25]
  if typ=='INCOMPLETE':bad.loc[idx,'complete']=False;bad.loc[idx,'status']='PARTIAL_PERIOD'
  else:bad.loc[idx,'close']=np.nan
  val=calculate_rsi(bad,cal,'daily').sort_values('input_period_end').reset_index(drop=True)
  check(typ+'_reset',val.raw_rsi.iloc[25:40].isna().all() and pd.notna(val.raw_rsi.iloc[40]))
 # Weekly/monthly are their own close sequences,not averages of daily oscillators.
 for freq in ['weekly','monthly']:
  check(freq+'_version_units',result.loc[result.input_frequency.eq(freq),'window_units'].eq(freq+'_bars').all())
 check('no_scoring_clock_means_unusable',not gap.usable_at_scoring.any())
 check('frozen_all_prior_deliveries',all(sha(p)==h for p,h in frozen.items()))
 put('fixture_kernel_values.json',fixture_results)
 put('numeric_checks.json',{'status':'PASS','checks':checks,'total_checks':len(checks),'fixed_C_comparison':native_counts,
     'independent_decimal_hand_cases':len(real_hand),'real_rows':len(result),'numeric_rows':int(result.raw_rsi.notna().sum()),
     'first_output_positions':str(OUT/'first_output_positions.json'),'gap_policy':'reset then15 continuous valid bars',
     'not_done':['IC','labels','group returns','backtest','score/direction','full Nasdaq coverage']})
 put('execution_receipt.json',{'version':VERSION,'source_commit':SOURCE_COMMIT,'python':sys.version,'executable':sys.executable,
     'talib_installed':False,'compiler_command':compile_command,'C_shim_role':'include exact pinned rsi.c;TA_UNSTABLE returns0;no library install;not full TA-Lib wrapper',
     'command':f'.venv-qlib/bin/python -B "{__file__}"','source_bindings':{str(p):sha(p) for p in [CFILE,CFILE.with_suffix('.yaml'),CARD,CAL,
      TECH/'lookback_default_closeout/settings_and_macro_proof.json',TECH/'lookback_default_closeout/source_dependencies/include/ta_defs.h',
      TECH/'sources/pinned/src/ta_common/ta_global.c']},'code_sha256':{str(p):sha(p) for p in [OUT/'calculator.py',Path(__file__),shim]},
     'prior_deliveries_frozen':True,'external_data_sent':False,'new_tools_installed':False})
 print(json.dumps({'status':'PASS','checks':len(checks),'rows':len(result),'numeric':int(result.raw_rsi.notna().sum()),'C_comparison':native_counts}))

if __name__=='__main__':main()
