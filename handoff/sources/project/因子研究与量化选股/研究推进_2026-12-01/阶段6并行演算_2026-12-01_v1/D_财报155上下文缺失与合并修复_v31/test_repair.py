"""Focused public/artificial regressions, with expected failures preserved pre-fix."""
import copy,json,sys,argparse
from pathlib import Path
from fractions import Fraction as F
import fiscal_context as m
R=Path(__file__).resolve().parent

def run(output):
 a=R.parent/'A_D30财报上下文独立QA_v31';fixture=json.loads((a/'independent_artificial/own_fixture.json').read_text());facts=fixture['facts'];kw=fixture['kwargs'];kw['model_clocks']={(r['policy'],r['month']):r['at']for r in kw['model_clocks']};sid='ARTIFICIAL:QA_BLUE';checks=[];cases={}
 def check(name,ok):checks.append(dict(name=name,passed=bool(ok)))
 gap=[r for r in facts if not(r['security_id']==sid and r['dimension']=='ARQ'and r['reportperiod']=='2020-09-30')]
 c=m.FiscalContext(gap,**kw)
 for source,p,clock in [('OSAP:2026.10:GPlag_q','202012','2021-01-04T22:00:00Z'),('OSAP:2026.10:rd_sale_q','202112','2022-01-04T22:00:00Z')]:
  z=c.calculate(source,sid,p,clock);cases[source]=z;check('missing unknown '+source,z['state']=='HELD')
 # Target202012 rd_sale_q reads target-12; the removed2020-Q3 is irrelevant.
 z=c.calculate('OSAP:2026.10:rd_sale_q',sid,'202012','2021-01-04T22:00:00Z');check('irrelevant missing quarter does not globally block',z['state']=='FINITE')
 # Older unknown quarter cannot defeat a finite newer annual report.
 cat=[x for x in kw['report_catalog']if x['dimension']=='ARY'or x['reportperiod']<='2019-09-30'];keys={(x['dimension'],x['reportperiod'])for x in cat};rr=[copy.deepcopy(r)for r in facts if (r['dimension'],r['reportperiod'])in keys]
 for r in rr:
  if r['security_id']==sid and r['dimension']=='ARQ'and r['reportperiod']=='2019-09-30':
   r['values']['cashneq']=None;r['quality']['cashneq']='HELD_UNKNOWN'
 k=copy.deepcopy(kw);k['report_catalog']=cat
 older=m.FiscalContext(rr,**k).calculate('JKP153:cash_at',sid,'202012','2021-01-04T22:00:00Z');cases['older_unknown_quarter']=older
 check('finite annual newer than unknown quarter',older['state']=='FINITE')
 # Future model clock of the same irrelevant older Q is diagnostic only.
 k['model_clocks']['MONTH_END','2020-01']='2022-01-31T22:00:00Z'
 z=m.FiscalContext(rr,**k).calculate('JKP153:cash_at',sid,'202012','2021-01-04T22:00:00Z');cases['older_future_quarter']=z
 check('irrelevant Q future clock excluded',z['state']=='FINITE'and m.aware(z['latest_input_available_at'])<=m.aware('2021-01-04T22:00:00Z'))
 check('ignored older Q refs absent top level',all(ref['dimension']=='ARY'for ref in z['used']))
 check('ignored older Q diagnostics retained',z['details']['branches']['ARQ']['state']=='HELD'and bool(z['details']['branches']['ARQ']['used']))
 # Same-date annual priority remains valid even when Q is unknown.
 equalcat=[x for x in kw['report_catalog']if x['dimension']=='ARY'or x['reportperiod']<='2019-12-31'];ek=copy.deepcopy(kw);ek['report_catalog']=equalcat;equalkeys={(x['dimension'],x['reportperiod'])for x in equalcat}
 er=[copy.deepcopy(r)for r in facts if (r['dimension'],r['reportperiod'])in equalkeys]
 for r in er:
  if r['security_id']==sid and r['dimension']=='ARQ'and r['reportperiod']=='2019-12-31':r['values']['cashneq']=None;r['quality']['cashneq']='HELD_UNKNOWN'
 z=m.FiscalContext(er,**ek).calculate('JKP153:cash_at',sid,'202012','2021-01-04T22:00:00Z')
 check('equal date annual wins unknown Q',z['state']=='FINITE'and z['details']['required_branches']==['ARY'])
 # A more recent unknown quarter can still alter the final answer, so it is HELD.
 later=[copy.deepcopy(r)for r in facts]
 for r in later:
  if r['security_id']==sid and r['dimension']=='ARQ'and r['reportperiod']=='2020-06-30':r['values']['cashneq']=None;r['quality']['cashneq']='HELD_UNKNOWN'
 z=m.FiscalContext(later,**kw).calculate('JKP153:cash_at',sid,'202012','2021-01-04T22:00:00Z');check('newer unknown Q still held',z['state']=='HELD')
 # A proven newer Q NULL permits A fallback, and its null proof clock is necessary.
 for r in later:
  if r['security_id']==sid and r['dimension']=='ARQ'and r['reportperiod']=='2020-06-30':r['quality']['cashneq']='SOURCE_MISSING'
 z=m.FiscalContext(later,**kw).calculate('JKP153:cash_at',sid,'202012','2021-01-04T22:00:00Z')
 check('newer Q provenNULL requires both proofs',z['state']=='FINITE'and set(z['details']['required_branches'])=={'ARY','ARQ'})
 # A newer finite Q dominates an older unknown annual; it is not an old-good retry.
 newer=[copy.deepcopy(r)for r in facts]
 for r in newer:
  if r['security_id']==sid and r['dimension']=='ARY'and r['reportperiod']=='2019-12-31':r['values']['cashneq']=None;r['quality']['cashneq']='HELD_UNKNOWN'
 z=m.FiscalContext(newer,**kw).calculate('JKP153:cash_at',sid,'202012','2021-01-04T22:00:00Z')
 check('newer finite Q resolves older unknown A',z['state']=='FINITE'and z['details']['required_branches']==['ARQ'])
 # Both asset growth branches use the same corrected resolver and clock restriction.
 for source in ['JKP153:at_gr1','JKP-EXT251:at_gr3']:
  z=m.FiscalContext(rr,**k).calculate(source,sid,'202012','2021-01-04T22:00:00Z');cases[source]=z
  check('asset older Q future ignored '+source,z['state']=='FINITE'and z['details']['required_branches']==['ARY'])
  check('asset top refs only needed A '+source,all(ref['dimension']=='ARY'for ref in z['used']))
  check('asset Q future diagnostic retained '+source,z['details']['branches']['ARQ']['state']=='HELD'and any(ref.get('model_anchor_next_session_close')=='2022-01-31T22:00:00Z'for ref in z['details']['branches']['ARQ']['used']))
 # An unknown older quarter from long before every dependency does not stop quarterly math.
 early=[r for r in facts if not(r['security_id']==sid and r['dimension']=='ARQ'and r['reportperiod']=='2015-03-31')]
 z=m.FiscalContext(early,**kw).calculate('OSAP:2026.10:GPlag_q',sid,'202012','2021-01-04T22:00:00Z');check('unrelated old unknown not global held',z['state']=='FINITE')
 # Later known report carry legitimately shadows an earlier uncertain possible carry.
 z=m.FiscalContext(gap,**kw).calculate('OSAP:2026.10:GPlag_q',sid,'202103','2021-04-05T22:00:00Z')
 # GPlag_q also reads lag3 (202012), still uncertain, so this request remains held.
 check('unknown lag remains held despite known current',z['state']=='HELD')
 # Baseline actual scope still155, not a special-case exception list.
 check('exact155',len(m.SPEC)==155)
 failed=[x for x in checks if not x['passed']];result=dict(status='FAIL_EXPECTED_BEFORE_FIX'if failed else'PASS_FOCUSED_ARTIFICIAL',checks=checks,failures=len(failed),cases=cases,paid_body_reads=0)
 output.write_text(json.dumps(result,ensure_ascii=False,indent=2,default=str)+'\n');print(json.dumps(dict(status=result['status'],checks=len(checks),failures=len(failed))))
 return bool(failed)
if __name__=='__main__':
 p=argparse.ArgumentParser();p.add_argument('--output',type=Path,required=True);args=p.parse_args();sys.exit(run(args.output))
