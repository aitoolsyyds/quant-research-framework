import sys
sys.dont_write_bytecode=True
from pathlib import Path
from decimal import Decimal as D
import json
from moments import calculate,independent_skew
H=Path(__file__).resolve().parent;checks=[]
for name,x,n,state in [('population_skew',[0.,0.,1.]*5,15,'VALID'),('source_rows_not_valid_count',[None]+[.01*i for i in range(14)],15,'VALID'),('rows14_rejected',[.01*i for i in range(14)],14,'INSUFFICIENT_SOURCE_MONTH_ROWS'),('all_source_null',[None]*15,15,'NO_VALID_RETURN'),('flat',[.01]*15,15,'ZERO_VARIANCE_UNDEFINED'),('single_finite',[None]*14+[.1],15,'ZERO_VARIANCE_UNDEFINED'),('symmetric',[-.1,0.,.1]*5,15,'VALID')]:
    mx,sk,status=calculate(x,n);assert status==state
    q=independent_skew(x)if n>=15 else None
    assert (sk is None)==(q is None)
    if sk is not None:assert abs(D.from_float(sk)-q)<=D('1e-12')+D('1e-10')*abs(q)
    checks.append({'name':name,'status':status,'maximum':mx,'skew':sk,'oracle100':str(q),'pass':True})
(H/'artificial_tests.json').write_text(json.dumps({'count':len(checks),'checks':checks,'sourceNULLs_are_explicit_artificial_known_fixture_only':True},indent=2)+'\n');print('PASS7momentboundaries',flush=True)
