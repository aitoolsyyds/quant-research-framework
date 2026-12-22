from pathlib import Path
from fractions import Fraction as F
import importlib.util,sys,json,copy
sys.dont_write_bytecode=True
A=Path(__file__).resolve().parent;D=A.parent/'D_财报155共享上下文适配_v30'
s=importlib.util.spec_from_file_location('A31_probe_module',D/'fiscal_context.py');m=importlib.util.module_from_spec(s);sys.modules[s.name]=m;s.loader.exec_module(m)
x=json.loads((A/'independent_artificial/own_fixture.json').read_text());facts=x['facts'];kw=x['kwargs'];kw['model_clocks']={(r['policy'],r['month']):r['at'] for r in kw['model_clocks']}
sid='ARTIFICIAL:QA_BLUE';gap=[r for r in facts if not(r['security_id']==sid and r['dimension']=='ARQ' and r['reportperiod']=='2020-09-30')];c=m.FiscalContext(gap,**kw)
out=[c.calculate('OSAP:2026.10:GPlag_q',sid,'202012','2021-01-04T22:00:00Z'),c.calculate('OSAP:2026.10:rd_sale_q',sid,'202112','2022-01-04T22:00:00Z')]
assert all(r['state']=='SOURCE_NULL'for r in out)
# Supply same catalog row but explicit HELD_UNKNOWN: should not be indistinguishable from source absence.
old=next(r for r in facts if r['security_id']==sid and r['dimension']=='ARQ' and r['reportperiod']=='2020-09-30');unknown=copy.deepcopy(old)
for field in unknown['values']:unknown['values'][field]=None;unknown['quality'][field]='HELD_UNKNOWN'
u=m.FiscalContext(gap+[unknown],**kw);paired=[u.calculate('OSAP:2026.10:GPlag_q',sid,'202012','2021-01-04T22:00:00Z'),u.calculate('OSAP:2026.10:rd_sale_q',sid,'202112','2022-01-04T22:00:00Z')]
assert all(r['state']=='HELD'for r in paired)
# Allowed legitimate annual-only catalog remains finite (not all annual branches blocked).
ac=copy.deepcopy(kw);ac['report_catalog']=[r for r in ac['report_catalog']if r['dimension']=='ARY'];ann=[r for r in facts if r['dimension']=='ARY'];annual=m.FiscalContext(ann,**ac).calculate('JKP153:cash_at',sid,'202012','2021-01-04T22:00:00Z');assert annual['state']=='FINITE'
# Noncalendar fiscal year-end: year label is not converted to a December report.
item=dict(dimension='ARY',reportperiod='2019-06-30',fiscalperiod='2019-FY');row=copy.deepcopy(next(r for r in facts if r['security_id']==sid and r['dimension']=='ARY' and r['reportperiod']=='2019-12-31'));row.update(item);row.update(filing_day='2019-08-01',assumed_available_at='2019-08-03T19:00:00Z',locator='QA:JUNE_FY');k=copy.deepcopy(kw);k['report_catalog']=[item];j=m.FiscalContext([row],**k).calculate('JKP153:cash_at',sid,'201912','2020-01-06T22:00:00Z');assert j['state']=='FINITE' and F(j['raw_exact'])==F(row['values']['cashneq'])/F(row['values']['assets'])
result={'status':'CONFIRMED_LOCAL_SCOPE_FINDINGS','missing_physical_vs_explicit_unknown':{'missing_catalog_fact_returns':out,'explicit_held_unknown_returns':paired,'same_declared_catalog':True,'expected_missing_cache_state':'HELD or reject input-unresolved; not genuine SOURCE_NULL without explicit evidence'},'annual_only_valid_case':annual,'june_FY_case':j,'clarification':'Earlier independent rd_sale_q target202012 remained FINITE because formula consumes lag12. That observation is not the state defect; corrected probes target actual missing dependency months, without changing formula/seed/tolerance.'}
(A/'focused_probe_result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2,default=str)+'\n');print('PASS focused reproduction: 2 missingfacts SOURCE_NULL vs2 explicitunknown HELD; annual-only and JuneFY legal finite')
