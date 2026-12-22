"""Public analytical fixtures only. C's literal oracle is the independent answer."""
import importlib.util,json,sys
from decimal import Decimal as D,localcontext
from fractions import Fraction as F
from pathlib import Path
from rd_numeric_policy import annual_order,solve_window,transformed,gamma,mean_available
P=Path(__file__).resolve().parent;BASE=P.parent;CPATH=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/C_V21收入研发cohort独立语义与人工答案_v1/public_oracle.py')
spec=importlib.util.spec_from_file_location('D23_C_public_literal_only',CPATH);C=importlib.util.module_from_spec(spec);spec.loader.exec_module(C)
checks=[]
def check(name,actual,expected):assert actual==expected,(name,actual,expected);checks.append({'case':name,'actual':str(actual),'expected':str(expected),'pass':True})
x=list(map(F,range(1,14)));y=[None]+[3+2*x[t-1]for t in range(1,13)];years=list(range(2000,2013))
# Actual synthetic financial amounts are powersof2. Logs cancel analytically, C literal targets exact2.
sales=[1]
for t in range(1,13):sales.append(sales[-1]*2**int(y[t]))
X=[];Y=[]
for t in range(13):
 a,b=transformed(D(sales[t]),D(sales[t]*(2**int(x[t])-1)),D(sales[t]),D(sales[t-1])if t else None);X.append(a);Y.append(b)
results=[]
for n in range(1,6):
 want,state,freq=C.rowlag_rolling_gamma(x,y,years,12,n);got=gamma(X,Y,years,12,n)
 check('power2_lag'+str(n)+'_state',got['state'],'FINITE_DECIMAL80_PROJECT')
 with localcontext()as c:c.prec=100;error=abs(D(got['slope'])-D(want.numerator)/D(want.denominator))
 check('power2_lag'+str(n)+'_exact_target',error<=D('1e-60'),True);check('power2_lag'+str(n)+'_frequency',got['frequency'],str(freq));results.append(got)
check('five_gamma_mean',abs(D(mean_available(results)['value'])-2)<=D('1e-60'),True)
# Split rolling windows: do not compact missingpairs or usefrequency denominator afterpairdrop.
got=gamma(X,Y,years[:12]+[2015],12,1);check('FYgap_NULLfrequency_keep_OLS',got['state'],'FINITE_DECIMAL80_PROJECT');check('FYgap_frequencyNULL',got['frequency'],None)
a=[None]+[D(i)for i in range(1,7)];b=[None]+[D(i)for i in range(1,7)];check('NULLlagX_false_in_freqdenom',gamma(a,b,list(range(7)),6,1)['frequency'],'5/7')
check('last8rows_before_pairdrop',gamma([D(i)for i in range(12)],[D(i)if i<6 else None for i in range(12)],list(range(12)),11,1)['state'],'SOURCE_NULL_LT6_VALID_PAIRS')
check('fivepairs_NULL',solve_window(list(map(D,range(5))),list(map(D,range(5))))['state'],'SOURCE_NULL_LT6_VALID_PAIRS')
check('constantX_exactsingular',solve_window([D(1)]*8,list(map(D,range(8))))['state'],'HELD_EXACT_OR_PRECISION_SINGULAR')
check('zeroY_isvalidslope0',D(solve_window(list(map(D,range(8))),[D(0)]*8)['slope']),D(0))
for label,bv,state in [('below','1.9e-8','HELD_NEAR_SINGULAR_FIXED_DISPERSION'),('exact','2e-8','HELD_NEAR_SINGULAR_FIXED_DISPERSION'),('above','2.1e-8','FINITE_DECIMAL80_PROJECT')]:
 a=[D(0),D(bv)]*4;b=[2*v+D(1)for v in a];check('dispersion_'+label,solve_window(a,b)['state'],state)
check('heldgamma_not_skipna',mean_available([{'state':'FINITE_DECIMAL80_PROJECT','slope':'2'},{'state':'HELD_EXACT_OR_PRECISION_SINGULAR','slope':None}])['state'],'HELD_REQUIRED_GAMMA_NOT_CERTIFIED')
check('sourceNULLgamma_meanallowed',mean_available([{'state':'FINITE_DECIMAL80_PROJECT','slope':'2'},{'state':'SOURCE_NULL_LT6_VALID_PAIRS','slope':None}])['value'],'2')
# Frequency source3/8reject4/8keep: sufficientfinitepairs fromzeroX as legitimate input.
for xs,want in [([0,0,0,0,0,1,2,3,4],'SOURCE_NULL_FREQUENCY_LT_HALF'),([0,0,0,0,1,2,3,4,5],'FINITE_DECIMAL80_PROJECT')]:
 xx=list(map(D,xs));yy=[None]+[D(3)+2*xx[i-1]for i in range(1,9)];check('freq_'+want,gamma(xx,yy,list(range(9)),8,1)['state'],want)
base=[{'security_id':'ARTIFICIAL:1','fiscalperiod':'2020-FY','reportperiod':'2019-06-30'},{'security_id':'ARTIFICIAL:1','fiscalperiod':'2022-FY','reportperiod':'2021-03-31'}]
r=annual_order(base[::-1]);check('fyear_not_reportyear',[x['fiscal_year']for x in r['rows']],[2020,2022]);check('FYgap_not_inventyear',len(r['rows']),2);check('FYend_change_allowed_orderonly',r['state'],'ORDERED')
check('duplicateFY_aftervintage_held',annual_order(base+[dict(base[0],reportperiod='2019-12-31')])['state'],'HELD_DUPLICATE_FISCAL_YEAR_AFTER_VINTAGE_SELECTION')
check('duplicateidenticalrow_not_dedupguess',annual_order(base+[base[0]])['state'],'HELD_DUPLICATE_FISCAL_YEAR_AFTER_VINTAGE_SELECTION')
check('quarterlabel_rejected',annual_order([dict(base[0],fiscalperiod='2020-Q4')])['state'],'HELD_INVALID_FISCAL_YEAR_LABEL')
check('compactdate_rejected',annual_order([dict(base[0],reportperiod='20190630')])['state'],'HELD_INVALID_REPORTPERIOD')
check('crossentity_rejected',annual_order(base+[dict(base[1],security_id='ARTIFICIAL:2')])['state'],'HELD_CROSS_ENTITY')
check('FY_report_orderconflict',annual_order([base[0],dict(base[1],reportperiod='2018-12-31')])['state'],'HELD_FY_REPORT_ORDER_CONFLICT')
check('reference_float_precision_failure_held',solve_window(list(map(D,range(8))),[D(str(10**30+2*i))for i in range(8)])['state'],'HELD_NUMERIC_CROSSCHECK_FIXED_TOLERANCE')
check('nonfinite_input_held',solve_window([D('NaN')]+list(map(D,range(7))),list(map(D,range(8))))['state'],'HELD_NONFINITE_INPUT')
check('ART_annual_source_rejected',annual_order([dict(base[0],dimension='ART')])['state'],'HELD_NON_ARY_ROW')
# SourceIEEE versus mathematical precision explicitlynotclaimed equal at tinyR&D ratios.
with localcontext()as c:c.prec=80;xx,_=transformed(D(1),D('1e-30'),D(2),D(1))
check('tinyRD_Decimal_math_profile_positive',xx>0,True)
(P/'public_policy_checks.json').write_text(json.dumps({'status':'PASS_PUBLIC_POLICY_ONLY_NOT_ADOPTED_NOT_REAL_FACTOR_RUN','checks':checks,'count':len(checks),'C_literal_oracle_path':str(CPATH),'paid_rows_read':0,'V22_cache_reads':0,'numerical_policy_fixed_before_real_results':True},ensure_ascii=False,indent=2)+'\n');print('PASS_POLICY',len(checks))
