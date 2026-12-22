import json
from pathlib import Path
from fractions import Fraction as F
from calculator_v3 import calculate, ratio, InputState
from context import Cell, AnnualContext, causal_fill
P = Path(__file__).resolve().parent
checks = []
def check(name, value):
    assert value, name
    checks.append(name)
def c(value, status='VALID', end='2019-12-31'):
    return Cell(F(value) if value is not None else None, status, ({'reportperiod': end},))
current = {'assets':120,'assetsc':80,'cashneq':20,'cor':20,'inventory':30,'investmentsc':12,'investmentsnc':18,'liabilitiesc':40,'receivables':15,'revenue':60,'rnd':6,'sgna':6}
old = dict(current, assets=100, assetsc=70, cashneq=15, inventory=25, investmentsc=10, investmentsnc=15, revenue=50, rnd=5)
grid = {36:{k:c(v) for k,v in current.items()}, 24:{k:c(v,end='2018-12-31') for k,v in old.items()},12:{k:c(80 if k=='assets' else v,end='2017-12-31')for k,v in old.items()}}
expected={'GPlag':F(2,5),'OPLeverage':F(13,60),'OperProfRDLagAT':F(2,5),'CapTurnover':F(5,8),'salecash':F(3),'saleinv':F(2),'salerec':F(4),'sgr':F(1,5),'quick':F(5,4),'ChInv':F(1,22),'DelCOA':F(1,22),'DelLTI':F(3,110),'DelSTI':F(1,55),'rd_sale':F(1,10),'SurpriseRD':F(0)}
for name,want in expected.items():
    check(name+'_manual_fraction',calculate(name,AnnualContext(grid,36,ffill=name=='OperProfRDLagAT'))==want)
for policy,code in [(False,'HELD_UNBOUND_SOURCE_ZERO_DIVISION'),(True,'SOURCE_EXPLICIT_ZERO_NULL')]:
    try: ratio(F(1),F(0),policy)
    except InputState as exc: check('distinct_zero_policy_'+str(policy),exc.code==code)
    else: raise AssertionError('zero accepted')
filled=causal_fill({0:c(0,end='2017-12-31'),1:c(None,'SOURCE_MISSING','2018-12-31')})
check('FFILL_valid_zero_preserved',filled[1].value==0)
filled=causal_fill({0:c(4,end='2017-12-31'),1:c(None,'REJECTED_FIELD_QUALITY_4','2018-12-31'),2:c(None,'SOURCE_MISSING','2019-12-31')})
check('invalid_barrier_no_older_good',filled[1].status.startswith('REJECTED') and filled[2].value is None)
filled=causal_fill({0:c(4),1:c(None,'SOURCE_MISSING')})
check('same_period_old_vintage_not_reused',filled[1].value is None)
missing={36:dict(grid[36],sgna=c(None,'SOURCE_MISSING'))}
check('only_explicit_sgna_null_zero',calculate('OPLeverage',AnnualContext(missing,36))==F(1,6))
missing={36:dict(grid[36],sgna=c(None,'REJECTED_FIELD_QUALITY_4'))}
try: calculate('OPLeverage',AnnualContext(missing,36))
except InputState as exc: check('bad_parse_never_null_zero',exc.code.startswith('REJECTED'))
else: raise AssertionError('badparse filled')
try: calculate('CapTurnover',AnnualContext({36:grid[36],24:grid[24]},36))
except InputState as exc: check('calendar24_not_two_observations',exc.code=='ABSENT_CALENDAR_MODEL_MONTH_24')
else: raise AssertionError('lag compressed')
# Different report SOURCE_MISSING can follow the literal author forward fill.
filled=causal_fill({0:c(4,end='2018-12-31'),1:c(None,'SOURCE_MISSING','2019-12-31')})
check('author_causal_ffill_allowed',filled[1].value==4 and bool(filled[1].branches))
(P/'mechanism_checks_v3.json').write_text(json.dumps({'status':'PASS','check_count':len(checks),'checks':checks,'actual_source_fact_reads':0,'data':'ARTIFICIAL_ONLY'},indent=2)+'\n')
print('PASS',len(checks))
