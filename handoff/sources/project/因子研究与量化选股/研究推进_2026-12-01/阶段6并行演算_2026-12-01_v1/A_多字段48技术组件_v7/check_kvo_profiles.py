import sys
sys.dont_write_bytecode=True
from pathlib import Path
from fractions import Fraction
import json,collections
import pyarrow.parquet as pq
from kvo_source_conformance import run
H=Path(__file__).resolve().parent;c=json.loads((H/'contract.json').read_text())['functions']['TALIB::KVO'];j=json.loads((H/'dependency_windows.json').read_text());w=next(r for r in j['windows']if r['native_security_id']==108939 and r['start']=='2018-01-02');cols={f:[r[f]for r in w['rows']]for f in c['fields']};b,out,states=run(cols,c['parameters']);hist=pq.read_table(H/'real_history.parquet',filters=[('source_id','=','TALIB::KVO')]).to_pylist();assert len(hist)==len(out)==701;diffs=[]
for r,y in zip(hist,out):
 assert r['input_ordinal']>=b
 if list(map(float,r['native']))!=y:diffs.append({'ordinal':r['input_ordinal'],'native':r['native'],'independent_python_binary64':y})
assert not diffs
exactHL=[sum((Fraction.from_float(cols[f][t])for f in ['high','low','close']),Fraction(0))for t in range(756)];trend=1;branches=[]
for t in range(1,756):
 tr=1 if exactHL[t]>exactHL[t-1]else-1 if exactHL[t]<exactHL[t-1]else trend;src=states[t-1]
 if tr!=int(src['trend']):branches.append({'input_ordinal':t,'session':w['rows'][t]['session_date'],'source_ordinal':w['rows'][t]['parquet_physical_ordinal'],'binary64_HLC':src['hlc'],'exact_HLC_delta':str(exactHL[t]-exactHL[t-1]),'binary64_source_trend':src['trend'],'exact_sum_trend':tr})
 trend=tr
(H/'KVO_profile_diagnosis.json').write_text(json.dumps({'source_id':'TALIB::KVO','source_profile':'Python binary64 recurrence, originalbeta/K andoperationorder; separatefromidealMathreference','native_input_ordinal_begin':b,'vectors':len(hist),'scalars':2*len(hist),'native_vs_independent_source_profile_failed':diffs,'native_vs_exactmath_original_failed_scalars':1167,'branch_disagreements':branches,'branch_disagreement_count':len(branches),'stable_project':'KVO_CENTERED_SAME_FORMULA_v1; matchingdirectDecimalmath, not bitnativeequivalence','scope':'fixed3ID control includesonefullprefix; sourceCbody0newread,datafromalreadycommitteddependencyJSON','not_claimed':'not genericKVOsourcebugororiginaldefinitioneconomicvalidation'},ensure_ascii=False,indent=2)+'\n');print('KVOindependentsourceprofile',len(hist)*2,'exactfloatmatch; branchdiff',len(branches))
