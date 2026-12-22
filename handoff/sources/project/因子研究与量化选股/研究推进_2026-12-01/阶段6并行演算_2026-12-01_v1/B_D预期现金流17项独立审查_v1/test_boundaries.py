"""Artificial new CE/RD/CFO branches only; REAL answers are independent."""
from pathlib import Path
from fractions import Fraction as F
import importlib.util,json,sys
sys.dont_write_bytecode=True
H=Path(__file__).resolve().parent;D=H.parent/'D_JKP预期现金流算子_v14';sys.path.insert(0,str(D))
s=importlib.util.spec_from_file_location('b_v14_artificial',D/'operators.py');m=importlib.util.module_from_spec(s);s.loader.exec_module(m)
from flow_context import PurposeContext,strict_four_quarters
checks=[]
def cell(v,state='VALID'):return dict(value=F(v)if v is not None else None,state=state,refs=())
def rows():
 d={t:{f:cell(v)for f,v in dict(revenue=10,inventory=5,receivables=5,sgna=5,gp=5,cor=5,rnd=10,assets=100,assetsc=10,liabilitiesc=5,workingcapital=999,ebitda=6,ncfo=5,ncff=-20).items()}for t in [0,12,24,36,48,60]}
 d[60]['ncfo']=cell(20);d[60]['ncff']=cell(-10);d[48]['assets']=cell(50);d[0]['assets']=cell(20);d[0]['ncfo']=cell(1)
 return d
def ctx(r):return PurposeContext(r,60,'ARY')
def check(n,v):assert v,n;checks.append(n)
def reject(n,fn,prefix):
 try:fn()
 except m.InputIssue as e:check(n,e.code.startswith(prefix))
 else:raise AssertionError(n)
r=rows();r[48]['revenue']=cell(0)
check('CE_one_old_zero_other_positive_allowed',m.calculate('dsale_dinv',ctx(r),61)==1)
r[48]['revenue']=cell(None,'SOURCE_MISSING')
reject('CE_no_one_old_meanfallback',lambda:m.calculate('dsale_dinv',ctx(r),61),'SOURCE_MISSING_RAW_ROLE')
r=rows();r[48]['inventory']=cell(-5)
reject('CE_oldsum_zero_NULL',lambda:m.calculate('dsale_dinv',ctx(r),61),'SOURCE_CE_OLD_SUM_NOT_POSITIVE')
reject('CE_count24_NOTgreater',lambda:m.calculate('dsale_drec',ctx(rows()),24),'CACHE_CALENDAR_HISTORY_NOT_ABOVE_24')
check('NWC_CA_minusCL_not_nativeworkingcap',m.calculate('sale_nwc',ctx(rows()),61)==2)
r=rows();r[60]['assetsc']=cell(4)
reject('NWC_nonpositive_NULL',lambda:m.calculate('sale_nwc',ctx(r),61),'SOURCE_SAFE_DIV_DENOMINATOR_NULL_MODE3')
r=rows();r[60]['liabilitiesc']=cell(-2)
check('profitCL_mode1_negative_denominator_allowed',m.calculate('profit_cl',ctx(r),61)==-3)
check('RD_weights_sum3_overasset100',m.calculate('rd5_at',ctx(rows()),61)==F(3,10))
reject('RD_count48_NOTgreater',lambda:m.calculate('rd5_at',ctx(rows()),48),'CACHE_CALENDAR_HISTORY_NOT_ABOVE_48')
r=rows();r[24]['rnd']=cell(None,'SOURCE_MISSING')
reject('RD_missing_lag_no_fill0',lambda:m.calculate('rd5_at',ctx(r),61),'SOURCE_MISSING_RAW_ROLE')
check('ratio_change_12_not_delta_currentasset',m.calculate('ocf_at_chg1',ctx(rows()),61)==F(1,10))
check('scaled_delta_12_different',m.calculate('ocf_gr1a',ctx(rows()),61)==F(3,20))
check('ratio_change_60_both_denominators',m.calculate('cfoa_ch5',ctx(rows()),61)==F(3,20))
reject('ratio_change_count60_gate',lambda:m.calculate('cfoa_ch5',ctx(rows()),60),'CACHE_CALENDAR_HISTORY_NOT_ABOVE_60')
check('negative_financing_flow_mode1_kept',m.calculate('fincf_at',ctx(rows()),61)==F(-1,10))
check('financing_delta_negative_old_allowed',m.calculate('fincf_gr1a',ctx(rows()),61)==F(1,10))
r=rows();r[60]['ncfo']=cell(None,'SOURCE_MISSING')
reject('CFO_sourceNULL_unbound_fallback_HELD',lambda:m.calculate('ocf_at',ctx(r),61),'HELD_UNBOUND_NATIVE_DIRECT_HELPER_ALTERNATIVE_ncfo')
months=[2020*12+i for i in [2,5,8,11]];quarter={q:{'ncfo':cell(10*(i+1)),'ncff':cell(-(i+1)),'assets':cell(100+i)}for i,q in enumerate(months)};labels={q:'2020-Q'+str(i+1)for i,q in enumerate(months)};combined,_=strict_four_quarters(quarter,labels)
check('ARQ_CFO_singlequarters_sum100_not_YTDdiff40',combined[months[-1]]['ncfo']['value']==100)
check('ARQ_financing_sum_minus10',combined[months[-1]]['ncff']['value']==-10)
check('assets_not_accumulated',combined[months[-1]]['assets']['value']==103)
(H/'boundary_checks.json').write_text(json.dumps({'status':'PASS_NEW_CE_RD_CFO_BOUNDARIES','count':len(checks),'checks':checks,'real_cache_reads':0,'exit':0},indent=2)+'\n');print(len(checks),'PASS')
