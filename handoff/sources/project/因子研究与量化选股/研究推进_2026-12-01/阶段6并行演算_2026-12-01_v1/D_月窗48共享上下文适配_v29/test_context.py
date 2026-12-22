"""Literal artificial cases. Does not import old workers or read results/traces."""
import copy,json,math,resource,time
from fractions import Fraction as F
from pathlib import Path
from context import *
checks=[]
def check(name,ok):
 assert ok,name
 checks.append(name)
def bad(name,fn,code):
 try:fn()
 except ValueError as e:check(name,code in str(e));return
 raise AssertionError(name+' accepted')
def row(sid,m,value=0.03125,state='VALID',**kw):
 return dict(security_id=sid,month=m,value=value,state=state,origin='ARTIFICIAL',basis=RETURN_BASIS,unit=RETURN_BASIS,assumed_available_at=m+'-28T21:00:00Z',locator=sid+':'+m,**kw)
def p_row(sid,d,value,basis=PRICE_BASIS,state='VALID',**kw):
 return dict(security_id=sid,date=d,value=value,state=state,origin='ARTIFICIAL',basis=basis,unit='USD_PER_SHARE',assumed_available_at=d+'T22:00:00Z',locator=sid+':'+d,**kw)
def run():
 started=time.monotonic();sids=['ARTIFICIAL:A','ARTIFICIAL:B'];start=month_number('1998-01')
 rows=[row(sid,month_string(start+k),v)for sid,v in zip(sids,[0.03125,-0.03125])for k in range(252)]
 ctx=MonthlyContext(rows,{s:'1998-01'for s in sids});outputs=[]
 for sid,v in zip(sids,[F(1,32),F(-1,32)]):
  for month in ['2017-12','2018-12']:
   for source,spec in SPECS.items():
    if spec['group']=='HIGH52':continue
    p=spec['parameters'];out=ctx.calculate(source,sid,month,'2020-01-01T00:00:00Z');outputs.append(out)
    # Literal constant sequence: powers for compound windows, constant for all means.
    power=len(p['lags'])if p['kind']=='COMPOUND' else p['j']-p['i']if p['kind']=='RET_RI_RATIO'else None
    expected=(1+v)**power-1 if power is not None else v
    check(source+' '+sid+' '+month, out['state']=='FINITE' and math.isclose(out['raw_value'],float(expected),rel_tol=2e-13,abs_tol=2e-15))
    check('clock '+source+' '+sid+' '+month,clock(out['latest_input_available_at'])<=clock('2020-01-01T00:00:00Z'))
 # Long seasonal counts are calendar slots, including missing slots.
 short=ctx.calculate('JKP153:seas_16_20an',sids[0],'2017-11','2020-01-01T00:00:00Z')
 check('239-month warmup',short['reason']=='INSUFFICIENT_MONTH_COUNT' and short['details']['calendar_slot_count']==239)
 missing=[r for r in rows if not(r['security_id']==sids[0] and r['month']=='1999-12')]
 gap=MonthlyContext(missing,{s:'1998-01'for s in sids})
 check('240 logical not valid count',gap.calculate('JKP153:seas_16_20an',sids[0],'2017-12','2020-01-01T00:00:00Z')['details']['calendar_slot_count']==240)
 mrows=[row(sids[0],f'2020-{m:02d}')for m in range(1,13)]
 origin={sids[0]:'2020-01'}
 def calc(rs,source='OSAP:2026.10:Mom6m'):
  return MonthlyContext(rs,origin).calculate(source,sids[0],'2020-12','2021-01-04T21:00:00Z')
 rs=[r for r in mrows if r['month']!='2020-10']
 check('absent compound month stays NULL',calc(rs)['state']=='SOURCE_NULL')
 rs=copy.deepcopy(mrows);rs[9].update(state='PROVED_SOURCE_NULL',value=None,null_proof='ARTIFICIAL_EXPLICIT_SOURCE_NULL')
 check('proved existing null only zero OSAP',math.isclose(calc(rs)['raw_value'],float(F(33,32)**4-1)))
 check('JKP true NULL no fill',calc(rs,'JKP153:ret_6_1')['state']=='SOURCE_NULL')
 rs[9].update(state='HELD',reason='UNKNOWN_QUALITY');rs[9].pop('null_proof')
 check('unknown not zero or sourceNULL',calc(rs)['state']=='HELD')
 rs=copy.deepcopy(mrows);rs[9]['assumed_available_at']='2022-01-01T00:00:00Z'
 check('future used input held',calc(rs)['reason']=='FUTURE_INPUT_CLOCK')
 rs=copy.deepcopy(mrows);rs[11]['assumed_available_at']='2022-01-01T00:00:00Z'
 check('unused current clock not consumed Mom6',calc(rs)['state']=='FINITE')
 mr=[row(sids[0],month_string(month_number('2019-01')+k),None,'PROVED_SOURCE_NULL',null_proof='ARTIFICIAL_EXPLICIT_SOURCE_NULL')for k in range(24)]
 check('MR original allNULL guard',MonthlyContext(mr,{sids[0]:'2019-01'}).calculate('OSAP:2026.10:MRreversal',sids[0],'2020-12','2021-01-04T21:00:00Z')['reason']=='ALL_ORIGINAL_LAGS_MISSING')
 check('OSAP seasonal skips structural with fixed calendar lag',calc([mrows[0]],'OSAP:2026.10:MomSeasonShort')['raw_value']==0.03125)
 bad('duplicate month',lambda:MonthlyContext(mrows+[mrows[0]],origin),'DUPLICATE_SECURITY_MONTH')
 bad('wrong unit',lambda:MonthlyContext([dict(mrows[0],unit='PERCENT_RETURN')],origin),'ORIGIN_UNIT_OR_BASIS')
 bad('bool return rejected',lambda:MonthlyContext([dict(mrows[0],value=True)],origin),'FINITE_NUMBER_NOT_BOOL')
 bad('unproven NULL rejected',lambda:MonthlyContext([dict(mrows[0],value=None,state='PROVED_SOURCE_NULL')],origin),'SOURCE_NULL_PROOF')
 bad('strict invalid month',lambda:calc([dict(mrows[0],month='2020-13')]),'STRICT_YYYY_MM')
 bad('non artificial rejected',lambda:MonthlyContext([],{"SHARADAR:1":'2020-01'}),'ARTIFICIAL_NAMESPACE')
 bad('naive signal clock',lambda:calc(mrows) if False else ctx.calculate('JKP153:ret_1_0',sids[0],'2018-12','2021-01-01'),'AWARE_CLOCK')
 # Shared daily->strict monthly endpoints, two securities x multiple targets.
 ends={f'2020-{m:02d}':f'2020-{m:02d}-28'for m in range(1,5)}
 prices=[p_row(s,ends[f'2020-{m:02d}'],100*2**(m-1))for s in sids for m in range(1,5)]
 ep=MonthlyContext.from_daily_endpoints(prices,{s:'2020-01'for s in sids},ends)
 for s in sids:
  for target in ['2020-03','2020-04']:
   check('daily strict ratio '+s+target,ep.calculate('JKP153:ret_1_0',s,target,'2021-01-01T00:00:00Z')['raw_value']==1.0)
 missing=[r for r in prices if not(r['security_id']==sids[0]and r['date']=='2020-03-28')]+[p_row(sids[0],'2020-03-27',399)]
 ep2=MonthlyContext.from_daily_endpoints(missing,{s:'2020-01'for s in sids},ends)
 check('no lastvalid endpoint fallback',ep2.calculate('JKP153:ret_1_0',sids[0],'2020-03','2021-01-01T00:00:00Z')['state']=='HELD')
 bad('duplicate daily',lambda:MonthlyContext.from_daily_endpoints(prices+[prices[0]],{s:'2020-01'for s in sids},ends),'DUPLICATE_SECURITY_DATE')
 bad('calendar gaps rejected',lambda:MonthlyContext.from_daily_endpoints([r for r in prices if r['date']!='2020-02-28'],{s:'2020-01'for s in sids},{k:v for k,v in ends.items()if k!='2020-02'}),'CALENDAR_MONTH_GAP')
 # High52 must preserve intra-month peak and last-nonNULL P (not only monthend).
 hp=[]
 for s in sids:
  hp += [p_row(s,'2020-11-10',100,HIGH52_BASIS),p_row(s,'2020-11-28',50,HIGH52_BASIS),p_row(s,'2020-12-20',40,HIGH52_BASIS),p_row(s,'2020-12-28',None,HIGH52_BASIS,'PROVED_SOURCE_NULL',null_proof='ARTIFICIAL_EXPLICIT_SOURCE_NULL')]
 high=DailyPContext(hp)
 for s in sids:
  for target,answer in [('2020-11',0.5),('2020-12',0.4)]:
   out=high.calculate(s,target,'2021-01-01T00:00:00Z');outputs.append(out);check('High52 daily peak '+s+target,out['raw_value']==answer)
 check('High52 partial not12complete',out['details']['kernel_output']['valid_max_months']==2)
 check('High52 absent current',high.calculate(sids[0],'2021-01','2021-02-01T00:00:00Z')['state']=='SOURCE_NULL')
 held=copy.deepcopy(hp);held[0].update(value=None,state='HELD',reason='PRICE_QUALITY_UNKNOWN')
 check('High52 unknown held',DailyPContext(held).calculate(sids[0],'2020-12','2021-01-01T00:00:00Z')['state']=='HELD')
 future=copy.deepcopy(hp);future[0]['assumed_available_at']='2022-01-01T00:00:00Z'
 check('High52 future held',DailyPContext(future).calculate(sids[0],'2020-12','2021-01-01T00:00:00Z')['state']=='HELD')
 bad('High52 cannot closeadj or double-adjust',lambda:DailyPContext([p_row(sids[0],'2020-11-10',100,PRICE_BASIS)]),'ORIGIN_UNIT_OR_BASIS')
 onlynull=[p_row(sids[0],'2020-12-28',None,HIGH52_BASIS,'PROVED_SOURCE_NULL',null_proof='ARTIFICIAL_EXPLICIT_SOURCE_NULL')]
 check('High52 current allNULL remains missing',DailyPContext(onlynull).calculate(sids[0],'2020-12','2021-01-01T00:00:00Z')['reason']=='MISSING_CURRENT_P')
 old=hp+[p_row(sids[0],'2019-12-20',10000,HIGH52_BASIS)]
 check('High52 excludes 12-month-old extreme',DailyPContext(old).calculate(sids[0],'2020-12','2021-01-01T00:00:00Z')['raw_value']==0.4)
 partial=[mrows[0],mrows[2]]
 answer=calc(partial,'OSAP:2026.10:Mom12mOffSeason')
 check('OSAP mean skips absence without compressing calendar',answer['raw_value']==0.03125 and answer['details']['kernel_output']['effective_nonmissing_count']==1)
 exactnull=copy.deepcopy(mrows);exactnull[0]['assumed_available_at']='2020-01-28T21:00:00'
 bad('naive row clock rejected',lambda:MonthlyContext(exactnull,origin),'AWARE_CLOCK')
 bad('wrong High52 zero not sourceNULL',lambda:DailyPContext([p_row(sids[0],'2020-12-28',0,HIGH52_BASIS)]),'POSITIVE_P')
 check('48 IDs actually called',len({r['source_id']for r in outputs})==48)
 result=dict(status='PASS_ARTIFICIAL_COMPONENT_SELF_CHECK_NOT_ROOT_ACCEPTANCE',checks=len(checks),check_names=checks,output_cases=len(outputs),unique_sources=48,elapsed_seconds=time.monotonic()-started,maxrss_native=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,real_payload_reads=0,old_result_trace_body_reads=0)
 (ROOT/'artificial_results.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
 (ROOT/'artificial_calls.json').write_text(json.dumps(outputs,ensure_ascii=False,indent=2,allow_nan=False)+'\n')
 print(json.dumps({k:v for k,v in result.items()if k!='check_names'},ensure_ascii=False))
if __name__=='__main__':run()
