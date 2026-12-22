from pathlib import Path
from fractions import Fraction as F
import numpy as np,json
import components,reference
h=Path(__file__).resolve().parent;issues=[];cases=[];cl=np.tile(np.arange(300.,501.),(2,1));op=np.stack([2*cl[0],np.full(201,600.)])
for field,index in [('none',0),('open',200),('open',199),('open',0),('close',200),('close',199),('close',0),('close',50)]:
 o=op.copy();c=cl.copy()
 if field=='open':o[0,index]=np.nan
 elif field=='close':c[0,index]=np.nan
 a=components.calculate(o,c,[0,1]);b=reference.calculate(o,c,[0,1]);same=a==b
 if not same:issues.append({'field':field,'slot':index})
 cases.append({'missing_field':field,'slot':index,'first_N':a['first_denominator'],'second_N':a['second_denominator'],'security1_raw':str(a['raw'][1]),'reference_exact_match':same})
 if field=='open'and index==200:
  assert a['first_denominator']==2 and a['second_denominator']==1 and a['raw'][0]is None and a['raw'][1]==F(3,2)
 if field=='open'and index<200:assert a['first_denominator']==1 and a['second_denominator']==2
 if field=='close'and index==200:assert a['first_denominator']==a['second_denominator']==1
 if field=='close'and index<200:assert a['first_denominator']==1 and a['second_denominator']==2
try:components.history_component(op[0],cl[0])
except ValueError:pass
else:raise AssertionError('CURRENT_OPEN_MUST_NOT_BE_ARGUMENT_OF_HISTORY_COMPONENT')
r={'status':'PASS_ARTIFICIAL_COMPONENT_BOUNDARIES'if not issues else'ISSUES','cases':cases,'issues':issues,'new_real_data_reads':0,'old_v5_modified':False,'source_counterexample_old_other_security_value':'2','fixed_other_security_value':'3/2','strict_argument_shape_rejection':True};(h/'test_result.json').write_text(json.dumps(r,indent=2)+'\n');print(r);assert not issues
