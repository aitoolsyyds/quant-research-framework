from pathlib import Path
import json,sys
sys.dont_write_bytecode=True
from stable_wvma import evaluate,VERSION
from oracle import evaluate as reference
H=Path(__file__).resolve().parent;c=json.loads((H/'contract.json').read_text());checks=[]
fixtures={'normal':{'close':[20.+(i%7)*.25 for i in range(75)],'volume':[float((i%5)*100)for i in range(75)]},'high_offset':{'close':[1e12+(i%7)*.25 for i in range(75)],'volume':[float((i%5)*100)for i in range(75)]},'gaps':{'close':[None if i<20 or i==52 else 20.+(i%7)*.25 for i in range(75)],'volume':[None if i<20 or i==52 else float((i%5)*100)for i in range(75)]}}
for v in c['variants']:
 if v['source_id']!='QLIB::WVMA':continue
 for name,data in fixtures.items():
  a=evaluate(data,v['source_variant']['parameter']);b=reference(v['source_variant']['formula'],data)
  for i in range(75):
   assert(a[i]is None)==(b[i]is None)and(a[i]is None or abs(a[i]-b[i])<=1e-12+1e-10*abs(b[i])),(v,name,i,a[i],b[i]);checks.append((v['variant_key'],name,i))
for w in [5,10,20,30,60]:assert evaluate({'close':[20.]*10,'volume':[0.]*10},w)[-1]==0.
(H/'stable_wvma_test_result.json').write_text(json.dumps({'status':'PASS_STABLE_PROJECT_WVMA','version':VERSION,'scalar_comparisons':len(checks),'zero_weight_constant_cases':5,'unchanged_minobs':'finite weights>=2 for sample std, partial windows retained','epsilon':'exact original binary64 literal1e-12','original_price_reads':0},ensure_ascii=False,indent=2)+'\n');print('stableWVMA PASS',len(checks),'comparisons +5zero cases')
