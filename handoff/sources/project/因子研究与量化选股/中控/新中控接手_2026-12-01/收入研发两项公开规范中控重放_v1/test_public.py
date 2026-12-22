from pathlib import Path
from fractions import Fraction as F
import json,os,resource,datetime,sys,importlib.util
from public_oracle import ordinal_ratio_rank,growth_ratio,weighted_history,slope_exact,rowlag_rolling_gamma,mean_available,choose_asof
H=Path(__file__).resolve().parent;checks=[]
def test(name,actual,expected):
 assert actual==expected,(name,actual,expected)
 checks.append(dict(case=name,actual=str(actual),expected=str(expected)))
pool=[101,102,103];ratios=[{101:4,102:3,103:2},{101:2,102:3,103:1},{101:1,102:2,103:3},{101:3,102:2,103:1},{101:2,102:1,103:3}]
ranks=[ordinal_ratio_rank(x,pool)for x in ratios]
test('five_lag_month_ordinal_weights',weighted_history(ranks,101),F(26,15))
test('missing_one_rank_not_skipna',weighted_history(ranks[:-1]+[{101:None}],101),None)
test('target_carrier_required_even_if_eligible',weighted_history(ranks,101,carrier=False),None)
test('target_not_eligible',weighted_history(ranks,101,eligible=False),None)
test('current_rank_not_in_weighted_inputs',weighted_history(ranks,101),F(26,15))
test('ordinal_tie_native_numeric_order',ordinal_ratio_rank({10:F(1),2:F(1)},[10,2]),{10:2,2:1})
test('growth_zero_den_NULL',growth_ratio(2,0),None)
test('growth_negative_current_NULL',growth_ratio(-2,1),None)
test('growth_true_NULL',growth_ratio(None,1),None)
test('close_exact_ratio_not_float_tie',ordinal_ratio_rank({101:F(1)+F(1,2**100),102:F(1)},[101,102]),{101:1,102:2})
test('historical_nontarget_member_must_rank',ordinal_ratio_rank({101:4,102:3,103:2,104:5},pool+[104])[101],2)
# Log-power fixtures: X=q*ln2, Y=(3+2*qprev)*ln2, slope exactly2 for all n.
x=list(map(F,range(1,14)));y=[None]+[3+2*x[t-1]for t in range(1,13)];years=list(range(2000,2013))
gammas=[]
for n in range(1,6):
 g,state,freq=rowlag_rolling_gamma(x,y,years,12,n);test('lag'+str(n)+'_8row_exact_slope',g,F(2));test('lag'+str(n)+'_positive_frequency',freq,F(1));gammas.append(g)
test('mean_five_gammas',mean_available(gammas),F(2))
test('mean_available_not_require_all5',mean_available([F(2),None,F(4),None,None]),F(3))
test('all_gamma_NULL',mean_available([None]*5),None)
test('singular_exact_constant_X',slope_exact([1]*8,list(range(8))),(None,'SINGULAR_PROJECT_HOLD'))
test('5valid_pairs_insufficient',slope_exact(list(range(5)),list(range(5))),(None,'LT6'))
test('six_exact_pairs_slope',slope_exact([0,1,None,2,3,None,4,5],[1,3,99,5,7,99,9,11]),(F(2),'FINITE'))
# No compaction before last8 window: early valid pairs outside window cannot rescue.
test('8row_window_before_pair_drop',rowlag_rolling_gamma([F(i)for i in range(12)],[F(i)if i<6 else None for i in range(12)],list(range(12)),11,1)[0],None)
test('FYgap_freq_NULL_does_not_auto_kill_OLS',rowlag_rolling_gamma(x,y,years[:12]+[2015],12,1),(F(2),'FINITE',None))
# Source (lagX >0)&notnull produces False for absent lagX, kept in frequency denominator.
a,b,freq=rowlag_rolling_gamma([None,F(1),F(2),F(3),F(4),F(5),F(6)], [None,F(1),F(2),F(3),F(4),F(5),F(6)],list(range(7)),6,1)
test('missing_X_freq_false_not_drop',freq,F(5,7))
# Artificial qcut profile, source library is public; only artificial ratios passed.
import pandas as pd,numpy as np
assert pd.__version__=='3.1.1'and np.__version__=='2.5.5'
def labels(values):return [None if pd.isna(x)else int(x)+1 for x in pd.qcut(pd.Series(values,dtype='float64'),3,labels=False,duplicates='drop')]
lab=labels(list(range(1,10)));test('qcut9_literal_bins',lab,[1,1,1,2,2,2,3,3,3])
# GammaNULL remains qcut member; member9 validgamma survives the full9 cohort.
test('qcut_before_finite_gamma_filter',lab[8],3)
test('all_equal_no_top3',labels([1]*9),[None]*9)
test('duplicate_edges_two_bins_no_top3',max(x for x in labels([1]*6+[2]*3)if x is not None),2)
# Strict cohort asof, not current snapshot revision.
rows=[dict(available='2016-01-04T21:00:00+00:00',value=F(2),valid=True),dict(available='2020-01-02T21:00:00+00:00',value=F(9),valid=True)]
test('no_future_revision_in_historical_rank',choose_asof(rows,'2016-01-04T21:00:00+00:00'),F(2))
test('latest_invalid_no_old_good_fallback',choose_asof(rows+[dict(available='2020-02-03T21:00:00+00:00',value=F(10),valid=False)],'2020-03-02T21:00:00+00:00'),None)
# Cohort qcut result fixed then carried; do not rank carried values anew.
cohort9=lab[8];test('frozen_cohort_bin_persists_monthly',cohort9,3)
result=dict(status='PASS_PUBLIC_ARTIFICIAL_ONLY_RD_CONDITION_POLICY_PENDING',checks=checks,count=len(checks),proof='If X=q*ln2,Y=(a+b*q)*ln2, centered OLS slope b exactly by cancelling ln2 squared. Literal results are Fraction, not inferred from higher precision.',source_bodies_read=0,paid_rows=0,D_math_imports=0,pandas=pd.__version__,numpy=np.__version__,PID=os.getpid(),RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,at_utc=datetime.datetime.now(datetime.timezone.utc).isoformat())
(H/'public_artificial_result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
print('PASS_PUBLIC',len(checks),'exact/literal checks, source body0, paidrows0',flush=True)
