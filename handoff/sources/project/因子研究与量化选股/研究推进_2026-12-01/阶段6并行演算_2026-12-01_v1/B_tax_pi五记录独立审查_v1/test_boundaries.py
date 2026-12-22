"""Artificial tax mode3 and merge/invalid-latest checks only."""
from pathlib import Path
from fractions import Fraction as F
import importlib.util,sys,json
sys.dont_write_bytecode=True
H=Path(__file__).resolve().parent;D=H.parent/'D_tax_pi真实有限分支_v17';sys.path.insert(0,str(D))
s=importlib.util.spec_from_file_location('b_tax_artificial',D/'operators.py');m=importlib.util.module_from_spec(s);s.loader.exec_module(m)
from flow_context import PurposeContext,merge,InputIssue
checks=[]
def cell(v,state='VALID'):return {'value':F(v)if v is not None else None,'state':state,'refs':()}
def ctx(tax,pi):return PurposeContext({0:{'taxexp':cell(tax),'ebt':cell(pi)}},0,'ARY')
def check(n,yes):assert yes,n;checks.append(n)
for tax,pi,want in [(2,10,F(1,5)),(0,10,F(0)),(-2,10,F(-1,5))]:check('positivePI_tax_'+str(tax),m.calculate('tax_pi',ctx(tax,pi),1)==want)
for pi in [0,-10]:
 try:m.calculate('tax_pi',ctx(2,pi),1)
 except InputIssue as e:check('PI_nonpositive_'+str(pi),e.code=='SOURCE_NATIVE_EBT_NOT_POSITIVE')
 else:raise AssertionError(pi)
bad={-12:{'taxexp':cell(2),'ebt':cell(10)},0:{'taxexp':cell(3),'ebt':cell(None,'REJECTED_FIELD_QUALITY_4')}}
try:m.calculate('tax_pi',PurposeContext(bad,0,'ARY'),13)
except InputIssue as e:check('bad_latest_not_fallback_valid_oldermonth',e.code.startswith('REJECTED_FIELD_QUALITY_4'))
else:raise AssertionError('badlatest')
missing={0:{'taxexp':cell(2),'ebt':cell(None,'SOURCE_MISSING')}}
try:m.calculate('tax_pi',PurposeContext(missing,0,'ARY'),1)
except InputIssue as e:check('unknownPI_helper_held_not_fillzero',e.code.startswith('HELD_UNBOUND_NATIVE_DIRECT_HELPER_ALTERNATIVE_ebt'))
else:raise AssertionError('missingPI')
a={'value':F(0),'reportperiod':'2019-09-28','dimension':'ARY'};q={'value':F(1),'reportperiod':'2019-09-28','dimension':'ARQ'}
check('same_report_annual_zero_kept_not_falseyfallback',merge(a,q)[0]['dimension']=='ARY')
check('annualNULL_quarter_allowed',merge(a|{'value':None},q)[0]['dimension']=='ARQ')
check('newer_badNULLquarter_no_replacement_annual',merge(a,q|{'value':None,'reportperiod':'2019-12-28'})[0]['dimension']=='ARY')
(H/'boundary_checks.json').write_text(json.dumps({'status':'PASS_TAX_MODE3_AND_MERGE_BOUNDARIES','count':len(checks),'checks':checks,'REAL_input_reads':0,'exit':0,'scope':'latestbad contextreject notproof ofallnativehistoricalvintagebranches'},indent=2)+'\n');print(len(checks),'PASS')
