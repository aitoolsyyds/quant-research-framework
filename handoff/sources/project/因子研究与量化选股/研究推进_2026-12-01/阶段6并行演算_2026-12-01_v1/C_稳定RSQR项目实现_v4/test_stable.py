from pathlib import Path
import sys,json,math,resource
sys.dont_write_bytecode=True
H=Path(__file__).resolve().parent
from stable_ols import point,WINDOWS,VERSION
# Oracle preserved in frozen v3, which uses direct Fraction OLS; not production math.
sys.path.insert(0,str(H.parent/'C_共享时序算子扩展_v3'))
from oracle import qlib_scalar
from kernels import qlib_series
fixtures={'straight':[float(i+1)for i in range(90)],'offset_straight':[1e12+i for i in range(90)],'oscillation':[20.+(i%17)*.25 for i in range(90)],'offset_oscillation':[1e12+(i%17)*.25 for i in range(90)],'constant':[20.]*90,'NaN_calendar_gaps':[None if i%7==0 else 20.+(i%17)*.25 for i in range(90)],'all_NaN':[None]*90,'small_guard':[1.+(i%2)*1e-6 for i in range(90)],'threshold_boundary':[1.,1.+2e-5*math.sqrt(2)],'large_range':[1e200*(1.+(i%5)*.1)for i in range(90)]}
checks=[];issues=[];diagnostic=[]
for w in WINDOWS:
 variant={'formula':'Rsquare($close, %d)'%w}
 for name,values in fixtures.items():
  native=qlib_series(variant,values)
  for i in sorted(set(t for t in [0,1,4,19,59,len(values)-1]if t<len(values))):
   got=point(values,w,i);want=qlib_scalar(variant,values,i);a=got['raw'];ok=(a is None)==(want is None)and(a is None or abs(a-want)<=1e-12+1e-10*abs(want))
   entry={'window':w,'fixture':name,'index':i,'project':a,'Fraction_expected':want,'pass':ok,'source_native_diagnostic':native[i],'reason':got['reason']};checks.append(entry)
   if not ok:issues.append(entry)
  if name=='offset_straight':diagnostic.append({'window':w,'native_endpoint':native[-1],'project_endpoint':point(values,w)['raw'],'exact_OLS':1.})
 # Translation invariance for exactly representable quarters; no centered-data precision fiction.
 for i in [4,20,59,89]:
  a=point(fixtures['oscillation'],w,i)['raw'];b=point(fixtures['offset_oscillation'],w,i)['raw'];assert(a is None)==(b is None)and(a is None or abs(a-b)<=1e-12)
# Keep original missing slot positions: r2 for finite[1,2,4] at slots[0,1,3] is1.
z=point([1.,2.,None,4.],5);assert abs(z['raw']-1.)<=1e-12 and z['n_finite']==3
z=point([1.,2.,None],5);assert z['raw']is not None # source permits defined regression with current NaN
r={'status':'PASS_STABLE_PROJECT_ARTIFICIAL'if not issues else'ISSUES_STABLE_PROJECT','project_version':VERSION,'comparisons':len(checks),'checks':checks,'issues':issues,'source_diagnostics':diagnostic,'translation_checks':20,'current_missing_source_semantics_preserved':True,'source_body_reads':0,'peak_bytes':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'tolerance':{'atol':1e-12,'rtol':1e-10,'changed':False}}
(H/'test_result.json').write_text(json.dumps(r,ensure_ascii=False,indent=2,allow_nan=False)+'\n');print(json.dumps({k:v for k,v in r.items()if k not in ['checks','issues','source_diagnostics']},ensure_ascii=False));print('issues',len(issues));print(issues[:3])
