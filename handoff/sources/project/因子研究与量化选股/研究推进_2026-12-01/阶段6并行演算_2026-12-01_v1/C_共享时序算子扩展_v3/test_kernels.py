from pathlib import Path
import json,sys,math,resource,time
sys.dont_write_bytecode=True
from kernels import qlib_series,formulaic_series
from oracle import qlib_scalar,formulaic_scalar
H=Path(__file__).resolve().parent;c=json.loads((H/'contract.json').read_text());tol=c['policy']['tolerance'];started=time.monotonic();issues=[];checks=0;counts={}
fixtures={'short_ties':[20.,21.,21.,23.,22.,24.,24.],'constant':[20.]*65,'oscillating220':[20.+(i%17)*.25 for i in range(220)],'prefix_mid_gaps':[None]*12+[20.+(i%11)*.25 if i not in [33,44,85]else None for i in range(208)],'large_offset':[1e12+(i%17)*.25 for i in range(65)]}
def cmp(sid,key,name,t,a,b):
 global checks
 checks+=1
 if (a is None)!=(b is None)or(a is not None and abs(a-b)>tol['atol']+tol['rtol']*abs(b)):
  issues.append({'source_id':sid,'variant':key,'fixture':name,'index':t,'actual':a,'expected':b,'abs_diff':None if a is None or b is None else abs(a-b)})
for v in c['qlib_variants']:
 key=v['variant_key'];sid=v['source_id'];before=len(issues)
 for name,values in fixtures.items():
  out=qlib_series(v['source_variant'],values)
  for t in sorted(set(i for i in [0,1,4,19,59,len(values)-1]if i<len(values))):cmp(sid,key,name,t,out[t],qlib_scalar(v['source_variant'],values,t))
 # Full-prefix replay per transport chunk preserves native accumulated state.
 vals=fixtures['oscillating220'];full=qlib_series(v['source_variant'],vals);joined=[]
 for start in range(0,len(vals),47):joined+=qlib_series(v['source_variant'],vals[:start+47])[start:]
 assert joined==full,(sid,key,'chunk reset')
 counts[key]={'source_id':sid,'issues':len(issues)-before,'chunk_full_prefix_exact':True}
for s in c['formulaic_specs']:
 sid=s['source_id'];tree=s['exact_formula']['expression_tree'];before=len(issues)
 for name,vals in fixtures.items():
  out=formulaic_series(sid,vals)
  for t in sorted(set(i for i in [0,1,5,20,59,199,len(vals)-1]if i<len(vals))):cmp(sid,'exact_AST',name,t,out[t],formulaic_scalar(tree,vals,t))
 counts[sid]={'issues':len(issues)-before}
r={'status':'PASS_ARTIFICIAL_KERNELS'if not issues else'ISSUES_PRESERVED_NO_TOLERANCE_CHANGE','comparisons':checks,'issues':issues,'variants':counts,'fixture_rows':{k:len(v)for k,v in fixtures.items()},'new_source_reads':0,'time_seconds':time.monotonic()-started,'peak_bytes':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'tolerance':tol}
(H/'kernel_test_result.json').write_text(json.dumps(r,ensure_ascii=False,indent=2,allow_nan=False)+'\n');print(json.dumps({k:v for k,v in r.items()if k not in ['issues','variants','fixture_rows']}));print('issues',len(issues));print(json.dumps(issues[:10],ensure_ascii=False))
