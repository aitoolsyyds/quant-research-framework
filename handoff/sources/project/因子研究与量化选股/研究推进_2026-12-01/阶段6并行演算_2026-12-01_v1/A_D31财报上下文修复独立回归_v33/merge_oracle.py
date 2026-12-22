from pathlib import Path
from fractions import Fraction as F
from itertools import product
import json,sys,importlib.util
sys.dont_write_bytecode=True
A=Path(__file__).resolve().parent;D=A.parent/'D_财报155上下文缺失与合并修复_v31';sp=importlib.util.spec_from_file_location('A33_merge_public',D/'fiscal_context.py');m=importlib.util.module_from_spec(sp);sys.modules[sp.name]=m;sp.loader.exec_module(m)
# Literal original priority, independent of unknown-dominance implementation.
def source(a,q):
 if a['value'] is None:return q,'A_NULL_Q'
 if q['value'] is not None and q['reportperiod']>a['reportperiod']:return q,'Q_STRICTLY_FRESHER'
 return a,'A_PRIORITY'
choices=[('FINITE',F(0)),('FINITE',F(7)),('FINITE',F(-3)),('SOURCE_NULL',None),('HELD',None)]
orders=[('2019-12-31','2020-06-30'),('2020-06-30','2020-06-30'),('2020-06-30','2019-12-31')]
rows=[]
for (ast,av),(qst,qv),(ad,qd) in product(choices,choices,orders):
 a=dict(value=av,dimension='ARY',reportperiod=ad,state=ast,reason='LITERAL');q=dict(value=qv,dimension='ARQ',reportperiod=qd,state=qst,reason='LITERAL')
 possible=set()
 for aa,qq in product([None,F(-11),F(0),F(41)]if ast=='HELD'else[av],[None,F(-11),F(0),F(41)]if qst=='HELD'else[qv]):
  picked,_=source(dict(a,value=aa),dict(q,value=qq));possible.add(picked['value'])
 actual,why,required=m.resolve_merge({'ARY':a,'ARQ':q},source)
 if len(possible)>1:assert actual['state']=='HELD'
 else:
  expected=next(iter(possible));assert actual['value']==expected
  assert actual['state']==('SOURCE_NULL'if expected is None else'FINITE')
 rows.append(dict(annual_state=ast,quarter_state=qst,annual_value=str(av),quarter_value=str(qv),annual_report=ad,quarter_report=qd,literal_possible_values=sorted(str(x)for x in possible),actual_state=actual['state'],actual_value=str(actual['value']),required=required,why=why))
(A/'merge_independent_result.json').write_text(json.dumps(dict(status='PASS',checks=len(rows),method='expand each unknown intoNULL and3distinctfinitevalues throughliteral source priority; checkuniqueness',rows=rows,REAL_reads=0),indent=2)+'\n');print('PASS',len(rows),'independent expanded-unknown source-priority cases')
