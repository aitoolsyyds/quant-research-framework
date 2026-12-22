"""Small literal oracle on native-shaped but entirely artificial annual facts."""
from collections import Counter
from datetime import date,datetime,timezone
from decimal import Decimal
from pathlib import Path
import json
import os
import sys

import numpy as np
import pyarrow as pa

from history2 import FIELDS,calculate,history_components,Supply
from make_plan import H,MEAN,RD
from run import load_service,authorized,pack_anchor

ORD='parquet_physical_ordinal'
IDS=[101,202,303,404]
SIDS=[f'SHARADAR:{i}' for i in IDS]
TARGET='HISTORY:202105'
DAY_POLICY='D24_C68_MONTHEND_MEMBERSHIP_FINANCIAL_ASOF_STRICT_NEXT_CLOSE'


def close(d):
    return datetime(d.year,d.month,d.day,21,tzinfo=timezone.utc)


def scope():
    ranks=[dict(rank=f'HISTORY:{y}05',lag=f'HISTORY:{y-1}05') for y in range(2020,2015,-1)]
    now=dict(date_key='2021-06-01',known_at_model='2021-06-01T21:00:01+00:00',
             actual_available_at=None,actual_published_at=None)
    a=dict(target_node=TARGET,delayed_node=now,signal=now['known_at_model'],output_ids=[SIDS[0],SIDS[2]],
           ranks=ranks,candidate_rd_cohorts=[TARGET],delayed_eligible_count=3)
    return dict(anchors={'202105':a},target_keys=[dict(period_id='202105',source_id=x,security_id=s,
           signal_available_at=now['known_at_model']) for x in (MEAN,RD) for s in a['output_ids']])


def fixture(plan,service,unknown_eligible=False):
    subjects=[];qa=[];states=[];days=set()
    for y in range(2015,2022):
        month_end=date(y,5,31);following=date(y,6,1)
        days.update((month_end,following))
        key=f'HISTORY:{y}05';uses=[]
        if y==2021:
            uses=[dict(anchor='202105',source=RD,use='C68_TARGET_ARY_CARRIER_MEMBERSHIP',node=key),
                  dict(anchor='202105',source=RD,use='POSSIBLE_RELEASE_PLUS6_COHORT',node=key)]
        if 2016<=y<=2020:
            uses.append(dict(anchor='202105',source=MEAN,use='HISTORICAL_RANK',node=key,lag_node=f'HISTORY:{y-1}05'))
        n=dict(key=key,date_key=month_end.isoformat(),observation=month_end.isoformat(),policy=DAY_POLICY,
               known_at_model=close(month_end).isoformat(),asof_at=close(following).isoformat(),
               actual_available_at=None,actual_published_at=None)
        subjects.append(dict(node=n,uses=uses,necessary_numeric_fields=list(FIELDS) if y==2021 else ['revenueusd']))
        states.append([1,1,1,1 if y==2019 and unknown_eligible else 2])
        qa.append(dict(date=n['date_key'],counts={'ELIGIBLE':sum(x==1 for x in states[-1]),
                        'UNKNOWN':sum(x==2 for x in states[-1])},nodes=[dict(key=key,policy=DAY_POLICY,known_at=n['known_at_model'])]))
    states.append([1,1,1,2]);qa.append(dict(date='2021-06-01',counts={'ELIGIBLE':3,'UNKNOWN':1},nodes=[]))
    arrays=dict(native=np.array(IDS,dtype=np.int64),master_line=np.arange(2,6,dtype=np.int32),
       date=np.array([x['date'] for x in qa]),state=np.array(states,dtype=np.uint8))
    arrays['reason']=arrays['state'].copy()
    for key in ('exchange_line','life_line','sic_line'):arrays[key]=np.zeros_like(arrays['state'],dtype=np.int32)
    index=dict(dates=qa,actual_available_at=None,actual_published_at=None,exact_native_axis_count=4,
        state_codes=dict(EXCLUDED=0,ELIGIBLE=1,UNKNOWN=2),reason_codes={'OUT':0,'IN':1,'UNKNOWN':2})
    raw=[];quality=[];keys=[]
    for y in range(2010,2021):
        end=date(y,11,30);f=date(y,12,15);days.update((f,date(y,12,16)))
        for i,n in enumerate(IDS[:3]):
            o=len(raw);t='FAKE'+str(n);k=y-2010
            revenue=Decimal(100)
            usd=[Decimal(2**k),Decimal(3**k),Decimal('1.1')**k][i]*100
            rnd=[Decimal(11+k),Decimal(2)+Decimal(k)/10,Decimal(3)+Decimal(k)/10][i]
            raw.append({ORD:o,'native_security_id':n,'native_key_state':'EXACT_NATIVE_SNAPSHOT_NOT_ISSUER_ME',
                'ticker':t,'dimension':'ARY','date':f,'reportperiod':end,'public_date':f,'history_use_restriction':0,
                'row_issue_mask':0,'revision_state':'AR','fiscalperiod':str(y)+'-FY',
                'revenue':revenue,'revenueusd':usd,'rnd':rnd})
            q={ORD:o}
            for fl in ('ticker','dimension','date','reportperiod','fiscalperiod',*FIELDS):
                q.update({fl:0,'domain__'+fl:0})
            quality.append(q)
            keys.append({ORD:o,'k0':t,'k1':'ARY','k2':f.isoformat(),'k3':end.isoformat(),'source_key_context_equal':True})
    ds=tuple(sorted(days));sessions=(ds,tuple(close(d) for d in ds))
    c=service.components(plan,service.BoundReader(dict(prepared_bytes=0,control_bytes=16<<20)).read)
    r=service.NodeRoster(subjects,arrays,index,sessions,'ARTIFICIAL')
    e={sid:dict(master_rows=[dict(current_ticker='FAKE'+str(n),currency_snapshot='CAD',
              cik_candidate='FIXTURE',csv_record_number=i)]) for i,(sid,n) in enumerate(zip(SIDS,IDS,strict=True),2)}
    t={sid:dict(tickers=['FAKE'+str(n)]) for sid,n in zip(SIDS,IDS,strict=True)}
    f=pa.Table.from_pylist(raw)
    for name in FIELDS:
        f=f.set_column(f.schema.get_field_index(name),name,pa.array([x[name] for x in raw],pa.decimal256(76,18)))
    p=service.HistoryProvider(c,r,sessions,e,t,[])
    p.append_tape('ARTIFICIAL_ANNUAL_SOURCE',(f,pa.Table.from_pylist(quality),pa.Table.from_pylist(keys)),0,len(raw)-1)
    return p


def main():
    plan=json.loads((H/'history2_plan.json').read_bytes())
    supply=json.loads(Path(plan['prepared_readset']['path']).read_bytes())
    service=load_service(plan)
    math=history_components(plan['code'])
    p=fixture(supply,service)
    req=scope()
    out,qa=calculate(p,req,math)
    rows={(r['source_id'],r['security_id']):r for r in out}
    a=rows[MEAN,SIDS[0]];z=rows[RD,SIDS[2]]
    checks=[]
    def check(ok,name):
        assert ok,(name,[(r['source_id'],r['security_id'],r['value_status'],r['reason']) for r in out])
        checks.append(name)
    check(a['raw_value']==Decimal(2) and a['diagnostic']['ranks']==[2]*5,'LITERAL_FIVE_ORDERED_RANKS_MIDDLE')
    check(rows[MEAN,SIDS[2]]['raw_value']==Decimal(3),'OTHER_FULL_POOL_RANK')
    check(z['value_status']=='SOURCE_NULL' and z['reason']=='NOT_TOP_ANNUAL_COHORT_TERCILE'
          and z['diagnostic']['annual_cohort']=='202105','ANNUAL_RD_OWN_COHORT_LOW_TERCILE')
    check(rows[RD,SIDS[0]]['diagnostic']['annual_cohort']=='202105'
          and rows[RD,SIDS[0]]['diagnostic']['rd_intensity_tercile']==3,'PREDICTORS_ACTUAL_FULL_RD_COHORT_PORT')
    # For the top-intensity synthetic issuer, USD scales by exactly two each
    # year. Thus every Y equals log(2) and centered cross-product is zero.
    # The accepted Decimal80 arithmetic can leave a residual within its tolerance.
    rd_top=rows[RD,SIDS[0]]
    check(rd_top['value_status']=='FINITE' and abs(rd_top['raw_value'])<Decimal('1e-60'),
          'INDEPENDENT_CONSTANT_LOG_GROWTH_RD_SLOPE_ZERO')
    check(all(r['origin']=='ARTIFICIAL' and r['actual_published_at'] is r['actual_available_at'] is None for r in out),
          'ORIGIN_AND_ACTUAL_TIME_NOT_FABRICATED')
    check(all(n['reference_eligible']==3 and n['node_qualification']['UNKNOWN']==1 for n in qa['202105:'+MEAN].values()),
          'CONDITIONAL_QUALIFICATION_OWN_FULL_POOL_COUNTS')
    late=fixture(supply,service,unknown_eligible=True)
    held,accounting=calculate(late,req,math)
    held=[r for r in held if r['source_id']==MEAN]
    check(all(x['value_status']=='HELD' and x['raw_value'] is None and x['reason']=='HELD_UNKNOWN_RANK_DISTRIBUTION'
              for x in held)
          and accounting['202105:'+MEAN]['HISTORY:201905']['reference_eligible']==4,'UNKNOWN_ELIGIBLE_MEMBER_HELD_NOT_ZERO')
    source=Supply(p,math,req['anchors']['202105'],MEAN,'202105')
    lag=p.roster.nodes['HISTORY:201805']['node']; lag['asof_at']='2022-01-01T21:00:00+00:00'
    clockblocked=source.ranks(math.h.month('201905'))
    check(clockblocked[1]=='HELD_LAG_SNAPSHOT_AFTER_RANK_ASOF' and not clockblocked[2],'FUTURE_LAG_BLOCKS_PRIOR_TO_CELL_QUERY')
    packed=pack_anchor(out)
    for row in packed['rows']:
        original=rows[row['source_id'],row['security_id']]['input_locators']
        assert sorted(set(row['input_locators'])|set(packed['shared_input_locators'][row['shared_locator_set']]))==original
    checks.append('EXACT_REFERENCE_LOCATOR_SET_COMPRESSION')
    try:
        authorized(H/'fake.json','0'*64)
    except ValueError as er:
        check(str(er)=='CONTROLLER_RECEIPT_LOCATION','ARTIFICIAL_CANNOT_ADMIT_REAL_INPUT')
    else:raise AssertionError('Local fake receipt admitted.')
    ans=dict(status='D83_ARTIFICIAL_ONLY_PASS',pid=os.getpid(),checks=checks,synthetic_keys=len(out),
        expected_real_keys=len(plan['target_keys']),original_or_prepared_real_reads=0,labels_effects=0)
    path=Path(sys.argv[1]) if len(sys.argv)>1 else H/'artificial_results.json'
    with path.open('x') as f:json.dump(ans,f,ensure_ascii=False,indent=2);f.write('\n')
    print(ans['status'],ans['pid'],len(checks),flush=True)


if __name__=='__main__':
    main()
