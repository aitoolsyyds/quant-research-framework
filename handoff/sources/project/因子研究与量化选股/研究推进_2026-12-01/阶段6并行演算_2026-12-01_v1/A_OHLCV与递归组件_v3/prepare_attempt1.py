from pathlib import Path
import json,re,hashlib,subprocess,ctypes,collections
H=Path(__file__).resolve().parent;R=H.parents[2];M=R/'中控/新中控接手_2026-12-01';SRC=R/'资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned';OLD=H.parent/'A_共享价格计算组_v2';CACHE=OLD/'shared_OHLCV_cache_v1';S5=R/'研究推进_2026-12-01/阶段5顺序数据验收'
load=lambda p:json.loads(Path(p).read_text());sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
def bind(p):return {'path':str(p),'bytes':p.stat().st_size,'sha256':sha(p)}
def put(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
assert not(H/'READY.json').exists()
finite='avgprice medprice typprice wclprice bop ibs marketfi trange midprice adr rogerssatchell aroon aroonosc willr donchian cci chop choptr vwma cmf rvol'.split();state='ema rma obv ad atr natr nvi pvi pvt wad vwap'.split();candles='cdldoji cdlengulfing cdlmarubozu cdlspinningtop cdlhighwave cdllongleggeddoji cdldragonflydoji cdlgravestonedoji'.split();stable='sma linearreg linearreg_slope linearreg_intercept linearreg_angle tsf'.split();names=finite+state+candles+stable
allrows=load(OLD/'A283_all_groups.json');scope={r['source_id']:r for r in allrows};assert all('TALIB::'+n.upper()in scope for n in names)
# Effective frozen cards contain all parameter defaults; never substitute library recollection.
import importlib.util
s=importlib.util.spec_from_file_location('specs_v3',R/'研究推进_2026-12-01/阶段6计算正确性验收/A_全533候选分批规格修订_v2/read_specs.py');m=importlib.util.module_from_spec(s);s.loader.exec_module(m);specs={x['source_id']:x for x in m.effective_specs()}
release=load(S5/'B_阶段5用途消费门槛_v1/release_bindings.json');reg=load(release['inputs']['registry']['path']);reg=reg if isinstance(reg,list)else reg['records'];registry={r['source_id']:r for r in reg}
head=(OLD/'source_reference.c').read_text().split('#define var pinned_var_impl')[0]
head+='''#include <stddef.h>
#define TA_UNLIKELY(c) (c)
#define TA_UNSTABLE(a,b) 0
#define IS_FINITE(x) isfinite(x)
#define TA_EPSILON (0.00000000000001)
#define TA_IS_ZERO_SCALED(v,s) (fabs(v)<=(TA_EPSILON*(s)))
#define CIRCBUF_PROLOG_CLASS(name,type,size) double *name##_flow=0,*name##_volume=0; int name##_Idx=0,name##_Size=0
#define CIRCBUF_INIT_CLASS(name,type,size) do{name##_Size=(size);name##_flow=calloc(size,sizeof(double));name##_volume=calloc(size,sizeof(double));if(!name##_flow||!name##_volume)abort();}while(0)
'''
# cmf owns paired arrays in the pinned code; free both, all other rings one.
contracts={};include=[]
for n in names:
 sid='TALIB::'+n.upper();x=specs[sid];p=SRC/'ta_codegen/input'/n/(n+'.c');t=p.read_text();sig=re.search(r'TA_RetCode\s+'+n+r'\s*\((.*?)\)\s*\{',t,re.S)[1];arrays=re.findall(r'const double\s*\*?\s*(in\w+)(?:\[\])?',sig);outputs=re.findall(r'(?:double|int)\s*\*?\s*(out\w+)(?:\[\])?',sig);outputs=[o for o in outputs if o not in ['outBegIdx','outNBElement']];paramdefs=x['source_full_contract']['parameters'];params={v['name'].strip('`'):v['default']for v in paramdefs};yaml=p.with_suffix('.yaml').read_text();assert all('default: '+str(v)in yaml for v in params.values())
 category='STABLE_MATH_PROJECT'if n in stable else'STRICT_PREFIX_STATE'if n in state else'CANDLE_PREVIOUS_THRESHOLDS'if n in candles else'FINITE_LEAF_WINDOW';fields={'inReal':'close','inClose':'close','inHigh':'high','inLow':'low','inOpen':'open','inVolume':'volume'};inputfields=[fields[a]for a in arrays]
 contracts[sid]={'name':n,'source_id':sid,'source_version':x['source_version'],'parameters':params,'array_inputs':arrays,'fields':inputfields,'outputs':outputs,'output_integer':n.startswith('cdl'),'category':category,'formula':x['exact_formula'],'units':x['input_units'],'source_C':bind(p),'source_yaml':bind(p.with_suffix('.yaml')),'source_minimum':x['minimum_history_source_rule'],'input_bindings':registry[sid]['stage6_required_validation_conditions']['explicit_input_bindings'],'role_fields_actual_subset_required':True,'original_local_gates':x['local_gates'],'project_version':n.upper()+'_STABLE_SAME_MATH_v1'if n in stable else None}
 if n=='cmf':include+=['#undef CIRCBUF_DESTROY\n#define CIRCBUF_DESTROY(name) do{free(name##_flow);free(name##_volume);}while(0)\n']
 include+=['#include "'+str(p)+'"\n']
 if n=='cmf':include+=['#undef CIRCBUF_DESTROY\n#define CIRCBUF_DESTROY(name) free(name)\n']
# Candle defaults are fixed global table entries, not guesses from names.
settings={'BodyLong':(0,10,1.),'BodyVeryLong':(0,10,3.),'BodyShort':(0,10,1.),'BodyDoji':(1,10,.1),'ShadowLong':(0,0,1.),'ShadowVeryLong':(0,0,2.),'ShadowShort':(2,10,1.),'ShadowVeryShort':(1,10,.1),'Near':(1,5,.2),'Far':(1,5,.6),'Equal':(1,5,.05)}
head+=''.join(f'#define {k}_rangeType {v[0]}\n#define {k}_avgPeriod {v[1]}\n#define {k}_factor {v[2]}\n'for k,v in settings.items());head+='#include "'+str(SRC/'ta_codegen/input/helpers/candlestick.c')+'"\n'
wrapper=H/'source_reference.c';wrapper.write_text(head+''.join(include));cmd=['/usr/bin/clang','-shared','-fPIC','-O2','-fno-fast-math','-ffp-contract=off',str(wrapper),'-o',str(H/'source_reference.dylib')];r=subprocess.run(cmd,capture_output=True,text=True);put('compile_receipt.json',{'command':cmd,'exit':r.returncode,'stderr':r.stderr,'private_harness':'fixed source bodies unmodified, declared macros only; not official distribution ABI','CMF_ring':'paired flow/volume arrays as consumed by pinned code, calloc/free explicit','source_helpers':[bind(SRC/'ta_codegen/input/helpers/candlestick.c'),bind(SRC/'src/ta_common/ta_global.c'),bind(SRC/'src/ta_func/ta_utility.h')],'library':bind(H/'source_reference.dylib')if not r.returncode else None});assert r.returncode==0,r.stderr
lib=ctypes.CDLL(str(H/'source_reference.dylib'))
for sid,c in contracts.items():
 fn=getattr(lib,c['name']+'_lookback');fn.argtypes=[ctypes.c_double if 'Annualization'in p else ctypes.c_int for p in c['parameters']];fn.restype=ctypes.c_int;c['source_lookback']=fn(*c['parameters'].values());c['container_bars']=c['source_lookback']+1;c['dependency_policy']='all fields for full fixed19971231..20201231 prefix; earliest missing or gap=>NULL, no trim/resetseed'if c['category']=='STRICT_PREFIX_STATE'else'exact calendar window only; priorclose/candlethreshold windows included; no fill/compression'
put('contract.json',{'version':'ohlcv-state-candle-shared.3','status':'FROZEN_BEFORE_REAL_VALUES','functions':contracts,'fixed_IDs':[107345,108317,108939],'endpoint':'2020-12-31','strict_prefix_start':'1997-12-31','score_at':'2021-01-04T21:00:00+00:00','source_settings':{'compatibility':0,'unstable':0,'auto_stabilization':'OFF explicitlymacro; sourceauto arguments not evaluated','candle_settings':settings},'basis':'fixedsnapshot splitadjustedOHLC/volume preserved; closeadj/closeunadj not substituted; numeric validation only','actual_known_at':None,'tolerance':{'atol':'1e-12','rtol':'1e-10','OLS_atol':'1e-10','OLS_rtol':'1e-9','integer_patterns':'exact; branch disagreement remainsISSUE, not tolerance'},'source_vs_math':'native source lane, independent Fraction/Decimal80 math lane, Python float source-order recurrence lane separate; stable project lane only explicitly named six, retain native diagnostic','stable_authority':bind(M/'已知数值消减问题稳定项目实现裁定_v1.json'),'input_acceptance':bind(M/'共享OHLCV真实输入中控验收_v1.json'),'packet':bind(CACHE/'OHLCV_grid_REAL.parquet'),'cache_READY':bind(CACHE/'READY.json'),'scope':'40 new functions plus6 explicit stablemath lanes; all defaults fixed, no independent alpha count','new_source_body_reads':0,'future_effects':0})
# All 283 remain visible, not just source functions selected here.
for row in allrows:
 sid=row['source_id'];row['current_batch_state']='FROZEN_IMPLEMENTATION_WITH_ORACLE_TESTS_PENDING'if sid in contracts else'CONTROLLER_PRIOR_FIXED_CASE_ACCEPTED'if row['group']in ['A00_ALREADY_ACCEPTED_FIXED_CASE','A01_DIRECT_ROLLING17_NOW']else'WAIT_EXACT_ALGORITHM_COMPONENT_OR_WINDOW_REGISTRATION';row['preserved_local_gates']=True
 if row['group']=='A07_CANDLE_OHLC'and sid not in contracts:row['specific_next_gate']='53 remaining pattern branch-specific independent oracle not implemented; candle settings/helper shared but no automatic wholepattern approval'
put('A283_scope_registry.json',allrows);put('batch_summary.json',{'A_ids':283,'functions_this_batch':len(contracts),'new_source_functions':40,'explicit_stable_math_lanes':6,'categories':dict(collections.Counter(c['category']for c in contracts.values())),'candle61':{'this_batch8':candles,'remaining53':[r['source_id']for r in allrows if r['group']=='A07_CANDLE_OHLC'and r['source_id']not in contracts]},'all_other_IDs_preserved':True});print('prepared',len(contracts),'sourceCcompiled; realpacketreads0')
