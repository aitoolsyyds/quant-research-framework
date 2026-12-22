from pathlib import Path
import json,sys,math,time
sys.dont_write_bytecode=True
from native_adapter import evaluate as native
from oracle import evaluate as reference
H=Path(__file__).resolve().parent;c=json.loads((H/'contract.json').read_text());normal={f:[]for f in ['open','high','low','close','volume']}
for i in range(75):
 o=20.+i%7;cl=o+(.25 if i%3 else-.25)
 for f,v in {'open':o,'close':cl,'high':max(o,cl)+1.,'low':min(o,cl)-1.,'volume':float((i%5)*100)}.items():normal[f].append(v)
fixtures={'normal_zero_volume':normal,'partial_and_midgap':{f:[None if i<20 or i==52 else x for i,x in enumerate(v)]for f,v in normal.items()},'high_price_offset':{f:[x+1e12 if f!='volume'else x for x in v]for f,v in normal.items()}}
issues=[];stable_issues=[];compared=0;lookbacks={};t0=time.monotonic()
for v in c['variants']:
 for name,data in fixtures.items():
  actual,left=native(v['source_variant']['formula'],data);want=reference(v['source_variant']['formula'],data);lookbacks[v['variant_key']]=left
  for i in [0,1,4,19,59,74]:
   a,b=actual[i],want[i];compared+=1
   if(a is None)!=(b is None)or(a is not None and abs(a-b)>1e-12+1e-10*abs(b)):issues.append({'source_id':v['source_id'],'variant':v['variant_key'],'fixture':name,'index':i,'native':a,'expected':b})
  if 'Corr('in v['source_variant']['formula']:
   stable,_=native(v['source_variant']['formula'],data,stable_corr=True)
   for i in [0,1,4,19,59,74]:
    a,b=stable[i],want[i]
    if(a is None)!=(b is None)or(a is not None and abs(a-b)>1e-12+1e-10*abs(b)):stable_issues.append({'source_id':v['source_id'],'variant':v['variant_key'],'fixture':name,'index':i,'stable':a,'expected':b})
result={'status':'PASS_ARTIFICIAL_Q26'if not issues else'ISSUES_NATIVE_PRESERVED','comparisons':compared,'native_issues':issues,'stable_corr_issues':stable_issues,'max_left_lookback':max(lookbacks.values()),'lookbacks':lookbacks,'source_price_reads':0,'seconds':time.monotonic()-t0};(H/'test_result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2,allow_nan=False)+'\n');print('compared',compared,'native issues',len(issues),'stableCorrissues',len(stable_issues),'maxlookback',max(lookbacks.values()));print(issues[:6]);print(stable_issues[:3])
