import sys
sys.dont_write_bytecode=True
from pathlib import Path
from decimal import Decimal as D
from copy import deepcopy
import json
from operators import calculate,independent_exact
H=Path(__file__).resolve().parent;C=json.loads((H/'contract.json').read_text());checks=[]
def equal(a,b):
    if a is None or b is None:return a is b
    q=D(b.numerator)/D(b.denominator)
    return abs(D.from_float(a)-q)<=D('1e-12')+D('1e-10')*abs(q)
rows=[{'ret':.01+(i%7)*.001}for i in range(260)]
for spec in C['source_scope']:
    a=calculate(rows,spec);b=independent_exact(rows,spec);assert a['status']=='VALID'and equal(a['raw'],b)
    checks.append({'source_id':spec['source_id'],'status':a['status'],'raw':a['raw'],'Fraction':str(b),'pass':True})
by={r['name']:r for r in C['source_scope']}
# Existing sourceNULL is explicitly distinguished from structural gaps and unknown cause.
x=[{'ret':None,'operator_state':'PROVED_SOURCE_NULL'}for _ in range(40)]
assert calculate(x,by['Mom6m'])['raw']==0
assert calculate(x,by['MRreversal'])['status']=='ALL_ORIGINAL_LAGS_MISSING'
x=[{'ret':None,'operator_state':'STRUCTURAL_PROJECT_BOUNDARY'}for _ in range(40)]
assert calculate(x,by['Mom6m'])['raw']is None
assert calculate(x,by['Mom12mOffSeason'])['raw']is None
x=deepcopy(rows);x[-2]={'ret':None,'operator_state':'UNKNOWN_RETURN'}
assert calculate(x,by['Mom6m'])['status']=='UNKNOWN_RETURN_INPUT_HOLD'
# Offseason can average a partial project window; compound cannot drop missing factors.
x=[{'ret':.1}for _ in range(3)]
assert calculate(x,by['Mom12mOffSeason'])['raw']==.1
assert calculate(x,by['Mom6m'])['raw']is None
# MR one true lag, five proved sourceNULL produces only that factor, not allmissing.
x=[{'ret':None,'operator_state':'PROVED_SOURCE_NULL'}for _ in range(40)];x[-14]={'ret':.1}
assert equal(calculate(x,by['MRreversal'])['raw'],independent_exact(x,by['MRreversal']))
(H/'artificial_tests.json').write_text(json.dumps({'ID_checks':checks,'IDs':16,'additional_missing_boundary_checks':8,'known_sourceNULL_fixtures_not_real_proofs':True,'original_source_reads':0},indent=2)+'\n')
print('PASS16operators+8missingboundaries',flush=True)
