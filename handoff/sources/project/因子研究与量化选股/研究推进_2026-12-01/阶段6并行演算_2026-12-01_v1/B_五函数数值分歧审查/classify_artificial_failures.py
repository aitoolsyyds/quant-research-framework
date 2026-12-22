import sys,json,importlib.util
from pathlib import Path
from decimal import localcontext
sys.dont_write_bytecode=True
H=Path(__file__).resolve().parent;A=H.parent/'A_剩余18与非close接口_v6'
s=importlib.util.spec_from_file_location('B_classify',A/'oracle.py');o=importlib.util.module_from_spec(s);s.loader.exec_module(o)
fixtures={'flat':[7.]*180,'high_offset':[1e15+float((i%17)*2)+i*.25 for i in range(150)],'gapless_jump':[2. if i<60 else 200. if i<100 else 3. for i in range(150)],'alternating':[10.+(2. if i%2 else-1.)for i in range(150)]}
from collections import Counter
rows=[]
with localcontext()as c:
 c.prec=80
 for filename in ['artificial_math_tests.json','pressure_math_tests.json']:
  for record in json.loads((A/filename).read_text())['checks']:
   if not record['failed_scalars']:continue
   name=record['fixture'];sid=record['source_id'];counts=Counter();details=[]
   if sid.startswith('TALIB::HT_'):
    ctx={r[0]:r for r in o.hilbert_context(tuple(o.D(v)for v in fixtures[name]),37)}
    for failure in record['failures']:
     t=failure['ordinal'];N=int(ctx[t][4]+o.D('.5'));win=[ctx[j][1]if j in ctx else o.Z for j in range(t,t-N,-1)]
     complete=all(j in ctx for j in range(t,t-N,-1))
     isconstant=complete and len(set(win))==1
     isperiod2=complete and N%2==0 and all(win[j]==win[j%2]for j in range(N))
     classification='EXACT_ZERO_DFT_CONSTANT_WINDOW'if isconstant else'EXACT_ZERO_DFT_PERIOD2_EVEN_N'if isperiod2 else'NONZERO_OR_UNPROVEN_PROJECTION_SOURCE_STATE_REVIEW'
     counts[classification]+=1;details.append(dict(ordinal=t,output=failure['output'],N=N,classification=classification))
   elif sid=='TALIB::STC':counts['EXACT_RAMP_ZERO_RANGE_SOURCE_ROUNDING'if name in ['up','down']else'HIGH_OFFSET_RANGE_CANCELLATION_UNRESOLVED_FULL_STATE']+=record['failed_scalars']
   else:counts['MAMA_HIGH_OFFSET_CANCELLATION_SUSCEPTIBLE_NOT_FULL_ORACLE_PROOF']+=record['failed_scalars']
   rows.append(dict(table=filename,function=sid,fixture=name,scalars=record['failed_scalars'],classification_counts=dict(counts),details=details))
assert sum(r['scalars']for r in rows)==1199
(H/'all1199_classification.json').write_text(json.dumps(dict(status='CLASSIFICATION_NOT_NUMERIC_PASS',ordinary=447,pressure=752,rows=rows,limitations='DFT context from frozen mathematical oracle; zero-projection algebra exact in named shapes, source adaptiveN may differ; no claim all remainingstates independently proved'),indent=2)+'\n')
print(json.dumps([dict(function=r['function'],fixture=r['fixture'],counts=r['classification_counts'])for r in rows]))

