from pathlib import Path
from fractions import Fraction
import json,math,copy
from native import call
from predicate_oracle import answer
from rickshaw_project import evaluate,VERSION,PROFILE,FACTORS
H=Path(__file__).resolve().parent;sid='TALIB::CDLRICKSHAWMAN';limits=json.loads((H/'discovery_math_limits.json').read_text());fixtures=json.loads((H/'discovered_fixtures.json').read_text())[sid];checks=[]
def check(cols,name,expected=None,source_expected=None):
 q=evaluate(cols);d=evaluate(cols,True);assert q['raw']==d['raw']and q['predicates']==d['predicates'];assert q['raw']==answer(sid,cols);_,out=call(sid,cols)
 if expected is not None:assert q['raw']==expected
 if source_expected is not None:assert out[-1]==source_expected
 checks.append({'case':name,'columns':cols,'project_rational':q,'independent_Decimal200':d,'native_diagnostic':out[-1],'source_bit_equivalence_claimed':False,'pass':True})
for j,x in enumerate(limits):
 assert x['native']==100 and x['fresh_rational_predicate']==0;check(x['columns'],'retained_counterexample_'+str(x['synthetic_position']),0,100)
 q=evaluate(x['columns']);false=[i for i,v in enumerate(q['predicates'])if not v];assert false==([4]if x['synthetic_position']==98385 else[3])
 # Move the body across the exact implicated center/Near boundary, retain actual double operands.
 cols=x['columns'];hh=list(map(Fraction.from_float,cols['high']));ll=list(map(Fraction.from_float,cols['low']));near=FACTORS['Near']*sum(hh[i]-ll[i]for i in range(5,10))/5;mid=ll[-1]+(hh[-1]-ll[-1])/2;boundary=mid+near if false==[3]else mid-near;target=float(boundary);body=abs(cols['close'][-1]-cols['open'][-1])
 for label,t in [('rounded_boundary',target),('adjacent_down',math.nextafter(target,-math.inf)),('adjacent_up',math.nextafter(target,math.inf))]:
  d=copy.deepcopy(cols)
  if false==[3]:
   if cols['open'][-1]<=cols['close'][-1]:d['open'][-1]=t;d['close'][-1]=t+body
   else:d['close'][-1]=t;d['open'][-1]=t+body
  else:
   if cols['open'][-1]>=cols['close'][-1]:d['open'][-1]=t;d['close'][-1]=t-body
   else:d['close'][-1]=t;d['open'][-1]=t-body
  assert d['low'][-1]<=min(d['open'][-1],d['close'][-1])<=max(d['open'][-1],d['close'][-1])<=d['high'][-1];check(d,str(x['synthetic_position'])+'_'+label)
check(fixtures[0]['columns'],'positive_witness_exact100',100)
check({f:[10.]*11 for f in ['open','high','low','close']},'flat_negative_exact0',0,0)
# Decimal interpretation is shown separately, never silently substituted for binary64 literals.
report={'status':'PASS_EXPLICIT_PROJECT_PREDICATES_NOT_NATIVE_BIT_EQUIVALENCE','project_version':VERSION,'constant_profile':PROFILE,'factors_exact':{k:str(v)for k,v in FACTORS.items()},'source_original_counterexamples':4,'checks':checks,'count':len(checks),'source_values_retained':True,'source_body_reads':0,'controller_project_acceptance':None};(H/'rickshaw_project_tests.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n');print(json.dumps({'checks':len(checks),'project_version':VERSION,'source_mismatches_retained':4}))
