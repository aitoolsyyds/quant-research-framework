"""Same-vendor finite sample vs existing pinned frozen pure evaluators. No production runner."""
from pathlib import Path
import json,sys,importlib.util,hashlib,csv
sys.dont_write_bytecode=True
P=Path(__file__).resolve().parent;ROOT=P.parents[3];S=ROOT/'02_因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1';data=json.loads((P/'BQ_AAPL_36日输入投影.json').read_text());expected={r['date']:r for r in json.loads((P/'免费账号实测_无凭据投影.json').read_text())['bq_aapl_202012']};catalog=json.loads((S/'D_REAL统一计算入口_v46/catalog.json').read_text())['records'];pins={str(Path(p['path']).resolve()):p for p in json.loads((S/'C_有限窗口135共享上下文_v39/runtime_bindings.json').read_text())['closure']};reads={}
def record(p):
 p=p.resolve();d=p.read_bytes();h=hashlib.sha256(d).hexdigest();reads[str(p)]={'sha256':h,'closure_pin_found':str(p) in pins}
 if str(p) in pins:assert h==pins[str(p)]['sha256']
def module(name,path):
 record(path);sp=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(sp);sys.modules[name]=m;sp.loader.exec_module(m);return m
out=[]
for group,names in [('A_多字段48技术组件_v7',['AO']),('A_OHLCV与递归组件_v3',['CMF','DONCHIAN','RVOL']),('A_复合时序与Hilbert组件_v5',['HMA'])]:
 folder=S/group;record(folder/'contract.json');record(folder/'source_reference.dylib');native=module('native',folder/'native.py')
 stable=module('stable_project_ao',folder/'stable_project.py') if names==['AO'] else None
 for name in names:
  sid='TALIB::'+name;c=native.C[sid];assert c['parameters']==catalog[sid]['parameters'];nb=c.get('container_bars',c.get('lookback',0)+1)
  if name=='AO':nb=max(c['parameters'].values())
  for stop in range(len(data)-2,len(data)+1):
   rows=data[:stop][-nb:];fields={f:[float(r[['date','open','high','low','close','volume'].index(f)]) for r in rows] for f in c.get('fields',['close'])}
   if stable:begin,result=stable.call_project(sid,fields);v=result[-1]
   elif name=='HMA':begin,result=native.call(sid,fields['close']);v=result[-1]
   else:begin,result=native.call(sid,fields);v=[result[k][-1] for k in c['outputs']]
   aliases={'AO':['ao'],'CMF':['cmf'],'DONCHIAN':['dc_upper','dc_middle','dc_lower'],'RVOL':['rvol'],'HMA':['hma_20']}[name]
   for component,key,value in zip(c['outputs'],aliases,v):
    ext=expected[rows[-1][0]][key];out.append({'定义ID':sid,'分量':component,'日期':rows[-1][0],'API值':ext,'冻结纯核_同供应商输入':value,'绝对差':abs(ext-value),'输入日数':len(rows),'核参数与当前目录一致':True,'范围':'有界三日同供应商算术诊断，非Sharadar全市场正式替代'})
with (P/'BQ新增5项_冻结纯核同源输入三日对照.csv').open('w',encoding='utf-8-sig',newline='') as f:
 w=csv.DictWriter(f,fieldnames=list(out[0]));w.writeheader();w.writerows(out)
summary={name:{'pairs':len(a:=[r for r in out if r['定义ID'].endswith('::'+name)]),'max_abs_difference':max(r['绝对差'] for r in a)} for name in ['AO','CMF','DONCHIAN','HMA','RVOL']};(P/'BQ新增5项_诊断统计.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2));(P/'BQ新增5项_代码与库哈希.json').write_text(json.dumps(reads,ensure_ascii=False,indent=2));print(json.dumps(summary,ensure_ascii=False,indent=2))
