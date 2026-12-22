"""Minimal source-window/NULL counterexamples, no real cache reads."""
from pathlib import Path
from fractions import Fraction as F
import importlib.util,json,sys
sys.dont_write_bytecode=True
H=Path(__file__).resolve().parent;A=H.parent/'A_市场66与月窗组件_v8'
def module(n,p):s=importlib.util.spec_from_file_location(n,p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m
j=module('b_artificial_jkp',A/'JKP31_monthly_price_index_components_v1/monthly.py')
o=module('b_artificial_osap',A/'OSAP16_monthly_operator_components_v1/operators.py')
b=module('b_independent_answers',H/'recompute.py')
checks=[]
def check(name,ok):assert ok,name;checks.append(name)
def seq(prices):return [dict(month=f'2000-{i+1:02d}',price=p,ret=(p/prices[i-1]-1) if i and p is not None and prices[i-1]is not None else None)for i,p in enumerate(prices)]
m=seq([1.,2.,6.,24.])
sp=b.jkp_spec('JKP153:ret_3_1');check('RI_excludes_current_return',j.calculate(m,sp)['raw']==5 and b.jkp_answer(m,sp)[0]==5)
sp=b.jkp_spec('JKP-EXT251:ret_3_0');check('RI_includes_current_for_i0',j.calculate(m,sp)['raw']==23 and b.jkp_answer(m,sp)[0]==23)
gap=seq([10.,None,12.,13.]);check('valid_price_endpoints_cannot_override_unknown_middle_returns',j.calculate(gap,b.jkp_spec('JKP153:ret_3_1'))['raw']is None)
check('left_censored_first_return_not_required_for_ret1_0',j.calculate(seq([2.,3.]),b.jkp_spec('JKP153:ret_1_0'))['raw']==.5)
months=[dict(month=f'2000-{i+1:02d}',price=1.,ret=(i+1)/100)for i in range(12)]
an=b.jkp_spec('JKP153:seas_1_1an');na=b.jkp_spec('JKP153:seas_1_1na')
check('fixed_annual_lag11_and_denominator1',abs(j.calculate(months,an)['raw']-.01)<1e-15)
check('fixed_nonannual_disjoint11_mean',abs(j.calculate(months,na)['raw']-.07)<1e-15)
nullannual=[dict(x)for x in months];nullannual[0]['ret']=None
check('cancelled_annual_NULL_still_blocks_nonannual_source_sum',j.calculate(nullannual,na)['raw']is None)
nonannualnull=[dict(x)for x in months];nonannualnull[-1]['ret']=None
check('annual_ignores_nonannual_NULL',j.calculate(nonannualnull,an)['raw']==.01)
check('nonannual_does_not_skip_source_NULL',j.calculate(nonannualnull,na)['raw']is None)
skip=b.osap_spec('OSAP:2026.10:Mom12mOffSeason')
check('OSAP_unselected_annual_NULL_not_generic_JKPgate',o.calculate(nullannual,skip)['status']=='VALID')
base=[dict(ret=.1,operator_state='VALID')for _ in range(11)]
source=[dict(x)for x in base];source[0]=dict(ret=None,operator_state='PROVED_SOURCE_NULL')
struct=[dict(x)for x in base];struct[0]=dict(ret=None,operator_state='STRUCTURAL_PROJECT_BOUNDARY')
unknown=[dict(x)for x in base];unknown[0]=dict(ret=None,operator_state='UNKNOWN_RETURN')
check('proved_existing_sourceNULL_filled0_counted_in_mean',abs(o.calculate(source,skip)['raw']-.09)<1e-15)
check('inserted_missing_month_skipped_mean_not_filled0',abs(o.calculate(struct,skip)['raw']-.1)<1e-15)
check('unknown_existing_return_HOLD_not0_or_skip',o.calculate(unknown,skip)['status']=='UNKNOWN_RETURN_INPUT_HOLD')
compound=b.osap_spec('OSAP:2026.10:Mom6m')
check('compound_cannot_drop_missingfactor',o.calculate(struct[-6:],compound)['raw']is not None) # missingrow lies outside selected window
broken=[dict(ret=.1,operator_state='VALID')for _ in range(6)];broken[0]=dict(ret=None,operator_state='STRUCTURAL_PROJECT_BOUNDARY')
check('compound_selected_missingfactor_NULL',o.calculate(broken,compound)['status']=='MISSING_REQUIRED_LAGS')
mr=b.osap_spec('OSAP:2026.10:MRreversal');missing=[dict(ret=None,operator_state='PROVED_SOURCE_NULL')for _ in range(19)]
check('MR_all_original_NULL_not_zero_compound',o.calculate(missing,mr)['status']=='ALL_ORIGINAL_LAGS_MISSING')
check('minimum_JKP_count_no_compressed_window',j.calculate(months[:11],an)['status']=='INSUFFICIENT_MONTH_COUNT')
check('OSAP_partial_history_mean_allowed_named_scope',o.calculate([dict(ret=.2,operator_state='VALID'),dict(ret=.3,operator_state='VALID')],skip)['raw']==.2)
(H/'boundary_checks.json').write_text(json.dumps({'status':'PASS_MINIMAL_WINDOW_NULL_COUNTEREXAMPLES','count':len(checks),'checks':checks,'REAL_rows':0,'source_math_imports_only_artificial':True,'exit':0},indent=2)+'\n');print(len(checks),'PASS')
