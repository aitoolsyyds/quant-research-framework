"""Read-only, one security, 34 existing calendar month endpoints; no research pipeline publication."""
from pathlib import Path
import json,sys,hashlib,importlib.util,csv,ast,ctypes,math,collections
sys.dont_write_bytecode=True
P=Path(__file__).resolve().parent;ROOT=P.parents[3];S=ROOT/'02_因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1';response=P/'BQ32_AAPL2018_2020_实际免费响应.json';wire=json.loads(response.read_text());merged={};meta={}
for run in wire['runs']:
 assert len(run['response']['data'])==756
 for m in run['response']['metadata']['indicators']:meta[m['id']]=m
 for r in run['response']['data']:
  day=r['date'];prior=merged.setdefault(day,{})
  for k,v in r.items():
   if k in prior:assert prior[k]==v,(day,k)
   prior[k]=v
rows=[merged[d]for d in sorted(merged)];assert rows[0]['date']=='2018-01-02' and rows[-1]['date']=='2020-12-31'
last={r['date'][:7]:i for i,r in enumerate(rows)};targets=[i for month,i in last.items()if month>='2018-03'];assert len(targets)==34
cat=json.loads((S/'D_REAL统一计算入口_v46/catalog.json').read_text())['records'];frozen_plan=json.loads((S/'C_REAL价格265共享接入_v44/plan.json').read_text())['records'];rb=json.loads((S/'B_递归77共享上下文_v28/bindings.json').read_text());fb=json.loads((S/'C_有限窗口135共享上下文_v39/runtime_bindings.json').read_text());fr=json.loads((S/'C_有限窗口135共享上下文_v39/routes135.json').read_text());pins={str(Path(x['path']).resolve()):x for x in fb['closure']+rb['public_code_pins']};reads={}
def record(p):
 p=p.resolve();b=p.read_bytes();h=hashlib.sha256(b).hexdigest();pin=pins.get(str(p));assert pin is not None,'UNPINNED:'+str(p);assert pin['sha256']==h and pin['bytes']==len(b),'DRIFT:'+str(p);reads[str(p)]={'sha256':h,'matches_existing_pin':True}
def load(name,p):
 record(p);spec=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(spec);sys.modules[name]=m;spec.loader.exec_module(m);return m
alias={'AO':['ao'],'CMF':['cmf'],'DONCHIAN':['dc_upper','dc_middle','dc_lower'],'HMA':['hma_20'],'MACD':['macd','macd_signal','macd_hist'],'ADX':['adx'],'PLUS_DI':['plus_di'],'MINUS_DI':['minus_di'],'AROON':['aroon_down','aroon_up'],'AROONOSC':['aroon_oscillator'],'SAR':['psar'],'SUPERTREND':['supertrend','supertrend_direction'],'ICHIMOKU':['tenkan_sen','kijun_sen','senkou_span_a','senkou_span_b'],'RSI':['rsi'],'WILLR':['willr'],'ROC':['roc'],'MOM':['mom'],'CMO':['cmo'],'PPO':['ppo'],'ULTOSC':['ultosc'],'BOP':['bop'],'ATR':['atr'],'NATR':['natr'],'BBANDS':['bb_upper','bb_middle','bb_lower'],'PERCENTB':['bb_percent_b'],'BBW':['bb_bandwidth'],'KC':['kc_upper','kc_middle','kc_lower'],'OBV':['obv'],'AD':['ad'],'ADOSC':['adosc'],'MFI':['mfi'],'RVOL':['rvol']}
modules={};contracts={};stable={}
for group in ['A_多字段48技术组件_v7','A_OHLCV与递归组件_v3','A_复合时序与Hilbert组件_v5','A_剩余18与非close接口_v6']:
 folder=S/group;record(folder/'contract.json');record(folder/'source_reference.dylib');n=load('native',folder/'native.py');modules[group]=n;contracts[group]=n.C
 if group.endswith('_v7'):stable[group]=load('_audit_stable7',folder/'stable_project.py')
 if group.endswith('_v5'):
  load('stable_fosc',folder/'stable_fosc.py');stable[group]=load('_audit_stable5',folder/'stable_project.py')
mom=load('_audit_mom',Path(fr['groups']['momroc']['operator']['path']));rsi=load('_audit_rsi',Path(rb['named']['RSI_reference']['path'])).PinnedRSIOracle(rb['RSI_policy']);out=[]
for name,fields_out in alias.items():
 sid='TALIB::'+name;catalog=cat[sid];recursive=frozen_plan[sid]['group']=='S03';group=next((g for g,c in contracts.items()if sid in c),None);c=contracts[group][sid]if group else None
 if c:assert c['parameters']==catalog['parameters'];assert c['outputs']==catalog['components']
 if recursive and name!='RSI':assert rb['records'][sid]['accepted_route']['registered_seed_start']=='2018-01-02'
 for i in targets:
  window=rows[:i+1]if recursive else rows[max(0,i-c['container_bars']+1):i+1]if c else rows[i-10:i+1];close=[float(r['close'])for r in window]
  if name in ['MOM','ROC']:values=[mom.raw(sid,close[-1],close[0],10)]
  elif name=='RSI':
   count=len(close);a=(ctypes.c_double*count)(*close);v=(ctypes.c_double*count)();beg=ctypes.c_int();cnt=ctypes.c_int();code=rsi.lib.rsi(0,count-1,a,14,ctypes.byref(beg),ctypes.byref(cnt),v);assert code==0;values=[v[cnt.value-1]]
  elif group.endswith('_v5'):
   if name in ['MACD','PERCENTB']:values=stable[group].endpoint(c['name'],close,c['parameters'])
   else:beg,z=modules[group].call(sid,close);values=z[-1]
  elif group.endswith('_v6'):beg,z=modules[group].call(sid,close);values=z[-1]
  else:
   inputs={f:[float(r[f])for r in window]for f in c['fields']}
   if name in ['AO','SUPERTREND']:beg,z=stable[group].call_project(sid,inputs);values=z[-1]
   else:
    beg,z=modules[group].call(sid,inputs);values=[z[k][-1]for k in c['outputs']]if isinstance(z,dict)else z[-1]
  assert len(values)==len(fields_out)==len(catalog['components'])
  for component,field,value in zip(catalog['components'],fields_out,values):
   ext=rows[i][field];diff=abs(value-ext)if ext is not None else None
   out.append({'定义ID':sid,'分量':component,'供应商字段':field,'日期':rows[i]['date'],'输入起日':window[0]['date'],'输入日数':len(window),'API值':ext,'冻结纯核_同源输入':value,'绝对差':diff,'相对差_以max1absAPI归一':diff/max(1,abs(ext))if diff is not None else None,'递归核固定2018起算':recursive,'冻结参数':json.dumps(catalog['parameters'],ensure_ascii=False),'输出状态':'NUMERIC_COMPARISON_NOT_PRODUCTION_ACCEPTANCE'})
with (P/'BQ32_34个月末_冻结纯核逐值对照.csv').open('w',encoding='utf-8-sig',newline='')as f:
 w=csv.DictWriter(f,fieldnames=list(out[0]));w.writeheader();w.writerows(out)
summary=[]
for name in alias:
 a=[r for r in out if r['定义ID']=='TALIB::'+name];finite=[r for r in a if r['绝对差']is not None];summary.append({'定义ID':'TALIB::'+name,'月份数':34,'比较分量数':len(a),'有限值对':len(finite),'最大绝对差':max(r['绝对差']for r in finite),'最大相对差_max1abs归一':max(r['相对差_以max1absAPI归一']for r in finite),'最后一月最大差':max(r['绝对差']for r in finite if r['日期']=='2020-12-31'),'本轮范围':'单股34月末，不是全市场验收'})
with (P/'BQ32_逐项数值诊断.csv').open('w',encoding='utf-8-sig',newline='')as f:
 w=csv.DictWriter(f,fieldnames=list(summary[0]));w.writeheader();w.writerows(summary)
(P/'BQ32_纯核哈希核对.json').write_text(json.dumps(reads,ensure_ascii=False,indent=2));(P/'BQ32_运行统计.json').write_text(json.dumps({'definitions':32,'months':34,'comparisons':len(out),'source_response_sha256':hashlib.sha256(response.read_bytes()).hexdigest(),'source_response_rows_per_batch':756,'all_three_batch_ohlcv_identical':True,'production_writes':False,'whole_history_factor_pipeline_started':False},ensure_ascii=False,indent=2));print(json.dumps(summary,ensure_ascii=False,indent=2))
