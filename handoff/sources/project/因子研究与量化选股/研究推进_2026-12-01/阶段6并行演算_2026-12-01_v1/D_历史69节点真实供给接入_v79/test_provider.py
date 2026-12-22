"""Literal small annual fixtures. No genuine prepared financial or roster inputs."""
from collections import Counter
from datetime import date,datetime,timezone
from decimal import Decimal
import json
import os
from pathlib import Path
import sys

import numpy as np
import pyarrow as pa

from history_provider import HistoryProvider,NodeRoster,components,FIELDS,ORD,NOTICE
from prepare_provider import BoundReader,H,signed_release

ROLL='HISTORY:202003'
NOW='HISTORY:202103'
LATE='HISTORY:202104'
AXIS=np.array([101,202,303,404],dtype=np.int64)
D=lambda x:date.fromisoformat(x)
Z=lambda d:datetime.combine(d,datetime.min.time(),tzinfo=timezone.utc)
CHECKS=[]
VALUES={
 's101_previous_usd':Decimal('76.125'),
 's101_current_usd':Decimal('114.250'),
 's101_current_native_revenue':Decimal('150.125'),
 's101_current_native_rd':Decimal('14.625'),
 's202_current_cohort':'HISTORY:202103',
 's303_native_revenue_state':'SOURCE_MISSING',
 's101_latest_bad_state':'HELD_UNKNOWN',
}


def check(cond,code):
    assert cond,code
    CHECKS.append(code)


def core_inputs():
    # Tiny local timeline. Omitted sessions have no bearing on this literal fixture.
    days=tuple(map(D,('2018-11-29','2018-11-30','2018-12-03','2019-11-27','2019-11-29','2019-12-02',
          '2020-03-31','2020-04-01','2020-11-27','2020-11-30','2020-12-01','2021-03-31',
          '2021-04-01','2021-04-05','2021-04-29','2021-04-30','2021-05-03')))
    def close(day):
        return Z(day).replace(hour=21).isoformat()
    clocks=tuple(datetime.fromisoformat(close(d)) for d in days)
    items=[]
    dated=[]
    cases=((ROLL,'2020-03-31','2020-04-01',(1,1,0,2),('OWN_LAG_ARY_SNAPSHOT',)),
          (NOW,'2021-03-31','2021-04-01',(1,1,1,0),('HISTORICAL_RANK','POSSIBLE_RELEASE_PLUS6_COHORT')),
          (LATE,'2021-04-30','2021-05-03',(1,0,1,2),('C68_TARGET_ARY_CARRIER_MEMBERSHIP','POSSIBLE_RELEASE_PLUS6_COHORT')))
    for key,old,cut,states,kinds in cases:
        q=dict(key=key,date_key=old,observation=old,known_at_model=close(D(old)),asof_at=close(D(cut)),policy=NOTICE,
               actual_published_at=None,actual_available_at=None)
        edges=[dict(use=k,anchor='202104',source='OSAP:2026.10:'+('MeanRankRevGrowth' if 'RANK' in k or 'LAG' in k else 'RDAbility'),
                    **({'lag_node':ROLL} if k=='HISTORICAL_RANK' else {})) for k in kinds]
        items.append(dict(node=q,uses=edges,necessary_numeric_fields=['revenueusd'] if key==ROLL else list(FIELDS)))
        dated.append(dict(date=old,counts=Counter({s:states.count(i) for i,s in enumerate(('EXCLUDED','ELIGIBLE','UNKNOWN'))}),
                          nodes=[dict(key=key,policy=NOTICE,known_at=q['known_at_model'])]))
    states=np.array([row[3] for row in cases],dtype=np.uint8)
    packet=dict(native=AXIS,master_line=np.array([2,3,4,5],dtype=np.int32),
        date=np.array([r[1] for r in cases]),state=states,reason=states.copy(),
        exchange_line=np.zeros(states.shape,dtype=np.int32),sic_line=np.ones(states.shape,dtype=np.int32),
        life_line=np.ones(states.shape,dtype=np.int32)*2)
    index=dict(dates=dated,exact_native_axis_count=4,origin='ARTIFICIAL_STANDIN',actual_published_at=None,
               actual_available_at=None,state_codes={'EXCLUDED':0,'ELIGIBLE':1,'UNKNOWN':2},
               reason_codes={'OUT':0,'IN':1,'UNCERTAIN':2})
    return (days,clocks),items,packet,index


def fixture():
    source=[
      (101,'2019-09-30','2019-11-29','100.250','76.125','10.250',True),
      (101,'2020-09-30','2020-11-30','150.125','114.250','14.625',True),
      (101,'2020-09-30','2021-04-01','999.000','999.000','999.000',False),
      (202,'2018-09-30','2018-11-30','90.000','65.000','7.000',True),
      (202,'2019-09-30','2019-11-29','97.000','68.000','8.000',True),
      (202,'2020-09-30','2020-11-30','105.000','76.000','9.000',True),
      (303,'2020-09-30','2020-11-30',None,'219.500','17.000',True)]
    row=[]
    quality=[]
    keys=[]
    for ordinal,(sid,rp,f,revenue,usd,rnd,good) in enumerate(source,20):
        ticker='SYM'+str(sid)
        fact={ORD:ordinal,'native_security_id':sid,'native_key_state':'EXACT_NATIVE_SNAPSHOT_NOT_ISSUER_ME' if good else 'OTHER',
              'ticker':ticker,'dimension':'ARY','date':D(f),'reportperiod':D(rp),'public_date':D(f),
              'history_use_restriction':0,'row_issue_mask':0,'revision_state':'AR','fiscalperiod':rp[:4]+'-FY',
              'revenue':Decimal(revenue) if revenue else None,'revenueusd':Decimal(usd),'rnd':Decimal(rnd)}
        row.append(fact)
        q={ORD:ordinal}
        for fl in ('ticker','dimension','date','reportperiod','fiscalperiod',*FIELDS):
            q.update({fl:2 if fact[fl] is None else 0,'domain__'+fl:0})
        quality.append(q)
        keys.append({ORD:ordinal,'k0':ticker,'k1':'ARY','k2':f,'k3':rp,'source_key_context_equal':True})
    facts=pa.Table.from_pylist(row)
    for f in FIELDS:
        i=facts.schema.get_field_index(f)
        facts=facts.set_column(i,f,pa.array([r[f] for r in row],type=pa.decimal256(76,18)))
    return facts,pa.Table.from_pylist(quality),pa.Table.from_pylist(keys)


def main():
    plan=json.loads((H/'provider_plan.json').read_bytes())
    reader=BoundReader(plan['caps'])
    c=components(plan,reader.read)
    sess,items,matrix,roster_index=core_inputs()
    roster=NodeRoster(items,matrix,roster_index,sess,'ARTIFICIAL')
    master={f'SHARADAR:{n}':{'master_rows':[dict(current_ticker='SYM'+str(n),currency_snapshot='CAD',
            cik_candidate='fixture',csv_record_number=i)]} for i,n in enumerate(AXIS,2)}
    routes={f'SHARADAR:{n}':dict(tickers=['SYM'+str(n)]) for n in AXIS}
    p=HistoryProvider(c,roster,sess,master,routes,[])
    p.append_tape('ARTIFICIAL_TAPE',fixture(),20,40)
    check(len(p.ordinal_part)==7 and not reader.seen,'ARTIFICIAL_ONLY_THREE_LANE_BIND')
    check(roster.slot(ROLL,'SHARADAR:404')['state']=='UNKNOWN' and roster.slot(NOW,'SHARADAR:303')['state']=='ELIGIBLE'
          and roster.members(ROLL)==('SHARADAR:101','SHARADAR:202'),'FULL_POOL_IS_NODE_OWN')
    n,o=p.rank_pair(NOW,ROLL,'SHARADAR:101')
    check(n['carrier']==D('2020-09-30') and o['carrier']==D('2019-09-30'),'NON_CALENDAR_FY_AND_OWN_LAG_CARRIERS')
    check(n['cell']['value']==VALUES['s101_current_usd'] and o['cell']['value']==VALUES['s101_previous_usd']
          and n['cell']['version_ordinals']==[21] and o['cell']['version_ordinals']==[20],'RANK_USES_USD_AT_OWN_CUTS')
    check(n['cell']['currency']=='USD' and n['cell']['reporting_currency']=='CAD' and n['cell']['scale_power10']==0
          and n['cell']['amount_role']=='OFFICIAL_USD_SCALE_0','USD_ROLE_NOT_NATIVE_OR_RESCALED')
    rv=p.report(NOW,'SHARADAR:101',n['carrier'],'revenue')
    rnd=p.report(NOW,'SHARADAR:101',n['carrier'],'rnd')
    check(rv['value']==VALUES['s101_current_native_revenue'] and rnd['value']==VALUES['s101_current_native_rd'] and
          rv['currency']==rnd['currency']=='CAD' and rv['source_parts']==['ARTIFICIAL_TAPE'],'EXACT_NATIVE_RD_FIELDS')
    check(n['cell']['cutoff'].startswith('2021-04-01') and o['cell']['cutoff'].startswith('2020-04-01')
          and n['cell']['actual_published_at'] is n['cell']['actual_available_at'] is None,'PIT_ASSUMPTION_NOT_ACTUAL')
    bad=p.report(LATE,'SHARADAR:101',D('2020-09-30'),'revenueusd')
    check(bad['state']==VALUES['s101_latest_bad_state'] and bad['value'] is None and bad['version_ordinals']==[22],
          'LATEST_BAD_HELD_NO_OLDER_FALLBACK')
    check(p.report(NOW,'SHARADAR:303',D('2020-09-30'),'revenue')['state']==VALUES['s303_native_revenue_state']
          and p.report(NOW,'SHARADAR:303',D('2020-09-30'),'revenueusd')['value']==Decimal('219.500'),'TRUE_NULL_FIELD_LOCAL')
    check(p.carrier_period(NOW,'SHARADAR:404')==(None,'HELD_UNPROVED_ARY_HISTORY'),'NO_UNPROVEN_ABSENCE_AS_NULL')
    co=p.release_cohort('202104',LATE,'SHARADAR:202')
    check(co['cohort']==VALUES['s202_current_cohort'] and co['reportperiod']==D('2020-09-30') and
          co['cohort_cutoff'].startswith('2021-04-01'),'RD_REPORT_PLUS_SIX_OWN_COHORT')
    blocked=p.release_cohort('202104',LATE,'SHARADAR:101')
    check(blocked['cohort'] is None and blocked['candidate_cohort']==NOW and
          blocked['state']=='HELD_UNRESOLVED_RD_TARGET_CARRIER','BAD_TARGET_DOES_NOT_ENABLE_RD_COHORT')
    annual=p.rd_rows(NOW,'SHARADAR:202')['rows']
    check([r['fiscalperiod'] for r in annual]==['2018-FY','2019-FY','2020-FY'] and
          [r['current_cohort_selection'] for r in annual]==[False,False,True],'RD_ANNUAL_ROWS_UNTRUNCATED_AND_FY_PRESERVED')
    p.scope_notices['SHARADAR:202']=[dict(native_id='SHARADAR:202',filing_day=D('2021-04-01'),
         available_at='2021-04-05T21:00:00+00:00',locator='ARTIFICIAL:NOTICE')]
    check(p.report(NOW,'SHARADAR:202',D('2020-09-30'),'revenue')['state']=='VALID' and
          p.report(LATE,'SHARADAR:202',D('2020-09-30'),'revenue')['reason']=='DEPENDENT_NONRELIANCE_SCOPE_REVIEW',
          'DATED_SCOPE_NOTICE_OWN_CUT_AND_UNKNOWN_RETAINED')
    cases=[
      (lambda:p.report(ROLL,'SHARADAR:101',D('2019-09-30'),'rnd'),'BOUND_NODE_NATIVE_REPORT_FIELD'),
      (lambda:p.rank_pair(NOW,LATE,'SHARADAR:101'),'DECLARED_RANK_LAG_ONLY'),
      (lambda:NodeRoster(items,matrix,roster_index,sess,'REAL'),'REAL_D66_EXACT_POOL'),
      (lambda:signed_release(H/'artificial_release.json','0'*64),'EXACT_CONTROLLER_INPUT_ONLY_RECEIPT')]
    for f,msg in cases:
        try:
            f()
        except ValueError as err:
            check(str(err)==msg,msg)
        else:
            raise AssertionError(msg)
    # Exercise the exact D51 callable reusable from the accepted source.
    def v(name,fd,tm,val):
        return dict(locator=name,filing_day=fd,known_at=tm,available_at=tm,quality='VALID',value=Decimal(val))
    pa0='2021-04-01T21:00:00+00:00'
    pa1='2021-04-05T21:00:00+00:00'
    pa2='2021-05-03T21:00:00+00:00'
    newest=v('new','2021-03-31',pa0,'11')
    earlier=v('old-late','2021-03-29',pa1,'99')
    note=dict(locator='L',available_at=pa0,resolution_at=pa1,resolution_locator='old-late')
    fail=c.d51.select_with_clearance([newest,earlier],[note],c.h.aware(pa2))
    fixed=v('late-filing','2021-04-02',pa1,'41')
    good=c.d51.select_with_clearance([newest,fixed],[dict(note,resolution_locator='late-filing')],c.h.aware(pa2))
    check(fail['quality']=='REJECTED_NONRELIANCE' and fail['value'] is None and good['value']==Decimal(41),
          'D51_NAMED_CLEARANCE_MUST_WIN_AT_OWN_CLOCK')
    report=dict(status='D79_ARTIFICIAL_PROVIDER_ONLY_PASS',pid=os.getpid(),checks=CHECKS,
                expected={k:str(v) for k,v in VALUES.items()},frozen_plan_nodes=len(plan['nodes']),artificial_fixture_rows=7,
                original_source_reads=0,real_prepared_reads=len(reader.seen),public_control_read_bytes=reader.control,
                formula_effect_label_calls=0)
    dest=Path(sys.argv[1]) if len(sys.argv)>1 else H/'artificial_result.json'
    with dest.open('x') as f:json.dump(report,f,ensure_ascii=False,indent=2);f.write('\n')
    print(report['status'],report['pid'],len(CHECKS),flush=True)


if __name__=='__main__':
    main()
