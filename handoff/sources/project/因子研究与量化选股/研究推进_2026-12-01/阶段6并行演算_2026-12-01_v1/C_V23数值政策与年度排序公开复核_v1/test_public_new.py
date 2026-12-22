from pathlib import Path
from decimal import Decimal as D,localcontext,ROUND_UP,ROUND_HALF_EVEN,getcontext
from fractions import Fraction as F
import importlib.util,sys,json,hashlib,resource,os
from pairwise_reference import answer
sys.dont_write_bytecode=True
H=Path(__file__).resolve().parent;P=H.parent/'D_收入研发实现数值合同_v23';sp=importlib.util.spec_from_file_location('C_test_D23_policy_target',P/'rd_numeric_policy.py');target=importlib.util.module_from_spec(sp);sp.loader.exec_module(target)
checks=[]
def test(name,actual,expected):
 assert actual==expected,(name,actual,expected)
 checks.append(dict(case=name,actual=str(actual),expected=str(expected)))
with localcontext()as c:
 c.prec=120;c.rounding=ROUND_HALF_EVEN
 for name,a in [('below',D('1e-8')*(1-D('1e-24'))),('equal',D('1e-8')),('above',D('1e-8')*(1+D('1e-24')))]:
  xs=[D(0)]*4+[2*a]*4;ys=[1+2*x for x in xs];exact=answer(xs,ys);r=target.solve_window(xs,ys)
  test('literal_'+name+'_slope',exact['slope'],F(2))
  if name!='above':test(name+'_must_hold',r['state'],'HELD_NEAR_SINGULAR_FIXED_DISPERSION')
  else:
   test('above_strict_threshold_finite',r['state'],'FINITE_DECIMAL80_PROJECT');test('above_slope',D(r['slope']),D(2))
  test(name+'_dispersion_decision',exact['near_hold'],name!='above')
 # Correct mathematical slope2 may still HOLD when float64Y loses every increment.
 xs=list(map(D,range(8)));ys=[D(10)**60+2*x for x in xs];exact=answer(xs,ys);r=target.solve_window(xs,ys)
 test('hugeoffset_true_slope',exact['slope'],F(2));test('QR_disagreement_is_held_not_solver_fallback',r['state'],'HELD_NUMERIC_CROSSCHECK_FIXED_TOLERANCE')
 # True zero slope finite, never blanket zero or singular by output alone.
 r=target.solve_window(xs,[D(3)]*8);test('true_zero_slope_finite',r['state'],'FINITE_DECIMAL80_PROJECT');test('true_zero_slope_value',D(r['slope']),D(0))
 # Context independent: explicit80 +HALFEVEN, no caller rounding leakage.
 old=getcontext().copy();getcontext().prec=9;getcontext().rounding=ROUND_UP
 try:r=target.solve_window(list(map(D,range(8))),[D(1)+2*D(x)for x in range(8)])
 finally:getcontext().prec=old.prec;getcontext().rounding=old.rounding
 test('ambient_precision_rounding_no_leak',D(r['slope']),D(2))
 test('held_gamma_not_dropped_from_mean',target.mean_available([dict(state='FINITE_DECIMAL80_PROJECT',slope='2'),dict(state='HELD_NEAR_SINGULAR_FIXED_DISPERSION',slope=None)])['state'],'HELD_REQUIRED_GAMMA_NOT_CERTIFIED')
 test('sourceNULL_gamma_may_exclude',D(target.mean_available([dict(state='FINITE_DECIMAL80_PROJECT',slope='2'),dict(state='SOURCE_NULL_LT6_VALID_PAIRS',slope=None)])['value']),D(2))
 test('legitimate_zero_gamma_kept',D(target.mean_available([dict(state='FINITE_DECIMAL80_PROJECT',slope='0'),dict(state='SOURCE_NULL_LT6_VALID_PAIRS',slope=None)])['value']),D(0))
 rows=[dict(security_id='SHARADAR:1',dimension='ARY',fiscalperiod='2021-FY',reportperiod='2020-09-30'),dict(security_id='SHARADAR:1',dimension='ARY',fiscalperiod='2018-FY',reportperiod='2018-12-31'),dict(security_id='SHARADAR:1',dimension='ARY',fiscalperiod='2020-FY',reportperiod='2020-03-31')]
 r=target.annual_order(rows);test('FYgap_shortyear_allowed',r['state'],'ORDERED');test('FY_not_reportperiod_year',[x['fiscal_year']for x in r['rows']],[2018,2020,2021])
 dup=rows+[dict(rows[-1],reportperiod='2020-04-30')];test('duplicateFY_never_latest_date_pick',target.annual_order(dup)['state'],'HELD_DUPLICATE_FISCAL_YEAR_AFTER_VINTAGE_SELECTION')
 unicode=[dict(rows[0],fiscalperiod='２０２１-FY')];test('ASCII_FY_only',target.annual_order(unicode)['state'],'HELD_INVALID_FISCAL_YEAR_LABEL')
 conflict=[dict(rows[-1],reportperiod='2021-10-31'),rows[0]];test('FY_date_conflict',target.annual_order(conflict)['state'],'HELD_FY_REPORT_ORDER_CONFLICT')
 result=dict(status='PASS_PUBLIC_NEW_BOUNDARIES_ONLY',checks=checks,count=len(checks),independent_math='exact pairwise identity, no D policy as answer',D_policy_calls='public artificial target comparisons only',paid_input_body_reads=0,real_rank_gamma=0,PID=os.getpid(),RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
 (H/'new_public_result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print('PASS_NEW_PUBLIC',len(checks),'RSS',result['RSS_bytes'],'realinput0',flush=True)
