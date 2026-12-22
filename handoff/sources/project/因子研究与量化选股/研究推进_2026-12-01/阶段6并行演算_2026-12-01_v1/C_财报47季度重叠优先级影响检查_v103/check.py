"""Trace and reproduce the quarterly overlap distinction without any real rows."""
import ast
import hashlib
import importlib
import json
import os
import sys
from dataclasses import replace
from datetime import date
from fractions import Fraction
from pathlib import Path
from types import SimpleNamespace

here = Path(__file__).resolve().parent
c102 = here.parent/'C_财报47余额增长事前独立预期_v102'
d96 = here.parent/'D_财报47余额增长完整月池准备_v96'
d31 = here.parent/'D_财报155上下文缺失与合并修复_v31'
b99 = here.parent/'B_财报8年季混合事前独立预期_v99'
paths = {
    c102/'delivery_manifest.json':'49afb74473efc1c0c79ea760dea602c7ae6d11402b13e75adffac330544c4764',
    c102/'oracle.py':'5e81ca5a26f142028968c198732a599466c10685a63324c11fcde03c94fc300f',
    d96/'source_windows.json':'8b3826491f6fd575843147b7afb81bb17bc580a10c67c58fc43fee035a666a58',
    d31/'fiscal_context.py':'4e0aa787f2db92f78e22180ab3b7a888c22a77d4d5fceb089c19a23d0ea991ce',
    b99/'mixed_oracle.py':'d4e08df190b67543d1362f30719af63863890a0f96e2b8e051ef2057562a7534',
}
contents = {path:path.read_bytes() for path in paths}
assert all(hashlib.sha256(contents[p]).hexdigest()==digest for p,digest in paths.items())
manifest=json.loads(contents[c102/'delivery_manifest.json'])
assert manifest['members']['oracle.py']['sha256']==paths[c102/'oracle.py']
contract=json.loads(contents[d96/'source_windows.json'])
assert len(contract['sources'])==47==manifest['source_count'] and manifest['component_count']==846
assert contract['interpretation']['report_age_range_inclusive']==[4,18]
assert contract['interpretation']['strict_four_quarters_sources']==0
sys.path.insert(0,str(c102))
o=importlib.import_module('oracle')
ord_name=o.ORD
F=Fraction
sid='SHARADAR:91000001'
days=['2019-08-15','2019-11-01','2020-08-03','2020-08-18','2020-09-02','2020-10-16',
      '2020-11-02','2020-11-03','2020-11-04','2020-11-09']
reference=o.Reference(dict(calendar=[(d,d+'T21:00:00+00:00') for d in days],notices=[]))
score=o.instant('2020-11-02T21:00:01+00:00')
target=o.month(date(2020,10,1))

def report(ordinal,dim,period,filing,cash,assets,liabilities,fiscal,quality=None):
    f={ord_name:ordinal,'cashneq':str(cash),'liabilitiesc':str(liabilities),
       'assets':str(assets),'fiscalperiod':fiscal,'source_row_group':0,
       'source_row_offset':ordinal,'revision_state':'AR','history_use_restriction':0}
    q={k:0 for field in ('assets','cashneq','liabilitiesc') for k in (field,'domain__'+field)}
    q.update(quality or {})
    filed,period=map(date.fromisoformat,(filing,period))
    evidence={'source_key_locator':{'k1':dim,'k3':period.isoformat()},'decoded_native_id':sid}
    return o.Vintage(f,q,evidence,filed,reference.following(filed),'USD',o.BOUND,((dim,period),),True)

old=report(1,'ARQ','2020-03-31','2020-09-01',20,240,100,'2020-Q1')
new=report(2,'ARQ','2020-06-30','2020-08-17',30,360,100,'2020-Q2')
prior1=report(3,'ARQ','2019-03-31','2019-08-14',15,150,100,'2019-Q1')
prior2=report(4,'ARQ','2019-06-30','2019-08-14',15,200,100,'2019-Q2')
annual=report(5,'ARY','2019-12-31','2020-08-01',10,200,100,'2019-FY')
tie=report(6,'ARY','2020-06-30','2020-08-17',40,400,100,'2020-FY')
future_vintage=report(7,'ARQ','2020-06-30','2020-11-03',90,900,100,'2020-Q2')
bad_vintage=report(8,'ARQ','2020-06-30','2020-10-15',99,900,100,'2020-Q2',{'cashneq':4})
same_month=report(9,'ARQ','2020-06-29','2020-08-17',70,700,100,'2020-Q2')

checks={}
def verify(name, actual, expected):
    assert actual==expected,(name,actual,expected)
    checks[name]=actual

# Execute only B99's two relevant pure functions without loading its module or input paths.
selected_names={'carry_dates','projected'}
b99_nodes=[x for x in ast.parse(contents[b99/'mixed_oracle.py']).body
           if isinstance(x,ast.FunctionDef) and x.name in selected_names]
assert {x.name for x in b99_nodes}==selected_names
env=dict(month=o.month,monthtext=o.monthtext,O=SimpleNamespace(as_date=o.as_date),
         Field=o.Field,replace=replace,iso=o.iso)
exec(compile(ast.Module(body=b99_nodes,type_ignores=[]),'B99_public_snippet','exec'),env)
synthetic_b99={}
for r in [old,new]:
    dim,rp=r.plausible[0]
    cell=o.Field(F(r.f['cashneq']),o.KNOWN,({'selected_filing_day':r.filing.isoformat()},))
    synthetic_b99[dim,rp]={'fields':{'cashneq':cell}}
carry1=list(env['carry_dates'](o.month(old.plausible[0][1]),old.filing)[0])
carry2=list(env['carry_dates'](o.month(new.plausible[0][1]),new.filing)[0])
verify('B99_artificial_fixture_has_same_month_collision',target in carry1 and target in carry2,True)
verify('B99_old_first_keeps_older_quarter',env['projected'](synthetic_b99,'ARQ',['cashneq'],target,sid,reference)
       [target]['cashneq'].value,F(20))

def eval_one(name, records):
    dims,error=o.catalog(records,score)
    assert error is None,error
    cache={}
    branches={dim:o.evaluate_branch(name,dim,axis,target,score,reference,sid,cache) for dim,axis in dims.items()}
    result,needed,_=o.merge(branches['ARY'],branches['ARQ'])
    return result,needed

records=[prior1,prior2,old,new,annual]
base,needed=eval_one('cash_cl',records)
verify('C102_newer_quarter_not_later_old_report_filing',base['reportperiod'],'2020-06-30')
verify('C102_newer_quarter_cash_cl',base['raw'],F(3,10))
verify('C102_merged_dimension',needed,('ARQ',))
verify('C102_actual_field_physical_ordinals',
       [leaf['source_ordinals'] for leaf in base['used'] if leaf['requested_field']!='ROW_MEMBERSHIP_ONLY'],
       [[2],[2]])
verify('C102_reversed_report_input_same_branch',eval_one('cash_cl',list(reversed(records))), (base,needed))
growth,_=eval_one('at_gr1',records)
verify('C102_assets_growth_uses_exact_same_dimension_lag',growth['raw'],F(4,5))
verify('C102_assets_growth_reads_exact_current_and_lag_ordinals',
       [leaf['source_ordinals'] for leaf in growth['used']],[[2],[4]])
verify('C102_same_date_finite_annual_wins',eval_one('cash_cl',[*records,tie])[0]['raw'],F(2,5))
verify('C102_future_amendment_does_not_enter_early_clock',eval_one('cash_cl',[*records,future_vintage])[0],base)
verify('C102_visible_bad_new_amendment_is_held',
       eval_one('cash_cl',[*records,bad_vintage])[0]['state'],'HELD')
verify('C102_different_report_days_same_month_do_not_select_an_arbitrary_first',
       o.catalog([*records,same_month],score)[1],'CONFLICT_MULTIPLE_NATIVE_REPORTS_IN_FISCAL_MONTH')

with (here/'result.json').open('x') as file:
    json.dump(dict(status='C102_846_NOT_EXPOSED_TO_B99_PROJECTED_MONTH_FIRST_WRITE_DEFECT',
                   pid=os.getpid(),checks=checks,check_count=len(checks),scope_keys=846,source_count=47,
                   original_rows_opened=0,prepared_inputs_opened=0,owned_sample_checkpoint_opened=0,
                   producer_values_opened=0,c102_expected_rows_recomputed=0,
                   public_inspected_sha256={str(k):v for k,v in paths.items()},
                   scope='Quarterly/monthly overlap regression only. No production arithmetic comparison.',
                   source_locations={'B99_OSAP':'mixed_oracle.py:252–276',
                                     'C102_fiscal_axis':'oracle.py:219–244',
                                     'C102_JKP_current_report':'oracle.py:346–349',
                                     'C102_AR_merge':'oracle.py:413–425',
                                     'D31_JKP_contract_paths':'fiscal_context.py:146–168,202–244,258–279'}),
              file,ensure_ascii=False,indent=2,default=str)
    file.write('\n')
print(f'C103_PASS pid={os.getpid()} artificial_checks={len(checks)} real_body_opens=0',flush=True)
