"""A64 independent artificial arithmetic and endpoint-context QA."""
from calendar import monthrange
from collections import Counter
from copy import deepcopy
from datetime import date,timedelta
from decimal import Decimal as D, ROUND_HALF_EVEN, localcontext
from fractions import Fraction as F
from hashlib import sha256
from importlib import util
from importlib.machinery import SourceFileLoader
import gzip
import json
import os
from pathlib import Path
import resource
import sys
import time
import traceback

H=Path(__file__).resolve().parent
NUM=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1')
PROJECT=NUM.parents[1]
TARGET=NUM/'A_HistoryBeta跨日期人工供给_v64'
MANIFEST='95f1b2a2a6f6f7e36a5248bfc879a3a260d42483638cb6116b82ea576f7bf292'
MEAN,RD,BETA=('OSAP:2026.10:'+s for s in ('MeanRankRevGrowth','RDAbility','BetaTailRisk'))
SOURCES=(MEAN,RD,BETA)
IDS=[f'ARTIFICIAL:{721+i*5}' for i in range(11)]
OUTPUT=IDS[-2:]
PERIODS=('201709','202404')
ROLES=dict(revenue='NATIVE_REVENUE',rnd='NATIVE_RD_EXPENSE',revenueusd='VENDOR_USD_REVENUE')
VERSIONS={MEAN:'SHARADAR_NASDAQ_ARY_USD_REVENUE_GROWTH_ORDINAL_6M_V21',
          RD:'SHARADAR_NASDAQ_ARY_USD_SALES_RD_INTENSITY_OLS8_6M_V21',
          BETA:'PROJECT_SHARADAR_QUALITY_CONDITIONED_NATIVE_PRICEINDEX_TAIL_BETA120ROWS_v2'}
UNITS={MEAN:'weightedordinalrank',RD:'log-sales-growth perlogRDintensity slope',BETA:'PRICE_INDEX_RETURN_PER_TAIL_EXPOSURE'}
ALLOWED={TARGET/n for n in ('delivery_manifest.json','public_input_pins.json','adapter.py')}
READS, CHECKS, DETAIL=[],{},{}
TOTAL=0


def audit(event,args):
    global TOTAL
    if event!='open' or not isinstance(args[0],(str,bytes,os.PathLike)):
        return
    f=Path(os.fsdecode(args[0])).resolve()
    if not f.is_relative_to(PROJECT) or f.is_relative_to(H):
        return
    if f.suffix=='.pyc' and not f.exists():
        return
    if f not in ALLOWED or f.suffix not in ('.py','.json'):
        raise RuntimeError(f'C67_UNLISTED_PUBLIC_READ:{f}')
    n=f.stat().st_size
    if TOTAL+n>64*2**20:
        raise ValueError('C67_CONTROL_CAP')
    TOTAL+=n
    READS.append(dict(path=str(f),bytes=n))


def mark(name,ok,evidence=None):
    CHECKS[name]=dict(ok=bool(ok),evidence=evidence)


def reject(name,action,token):
    try:action()
    except ValueError as e:mark(name,token in str(e),str(e))
    else:mark(name,False,'accepted')


def read(pin):
    p=Path(pin['path'])
    raw=p.read_bytes()
    assert len(raw)==pin['bytes'] and sha256(raw).hexdigest()==pin['sha256'],p
    return raw


def boot():
    sys.addaudithook(audit)
    data=(TARGET/'delivery_manifest.json').read_bytes()
    assert sha256(data).hexdigest()==MANIFEST
    m=json.loads(data)
    files={TARGET/p['path']:dict(p,path=str(TARGET/p['path'])) for p in m['members']}
    mark('33_frozen_member_sizes',len(files)==33 and all(p.stat().st_size==x['bytes'] for p,x in files.items()))
    pins={Path(x['path']):x for x in json.loads(read(files[TARGET/'public_input_pins.json']))}
    ALLOWED.update(pins)
    runtime={p:read(x) for p,x in pins.items() if p.suffix=='.py'}
    runtime[TARGET/'adapter.py']=read(files[TARGET/'adapter.py'])
    FIX=NUM/'C_A64历史排名滞后时点修复_v68'
    ALLOWED.add(FIX/'delivery_manifest.json')
    fixraw=(FIX/'delivery_manifest.json').read_bytes()
    assert sha256(fixraw).hexdigest()=='a46304194a3a60a27ae349e47bf43cbf08aa10906be3195af7b4ed5d9c16894c'
    fp=next(r for r in json.loads(fixraw)['files'] if Path(r.get('path',r.get('relative_path',''))).name=='adapter.py')
    fixpath=FIX/'adapter.py'
    ALLOWED.add(fixpath)
    runtime[fixpath]=read(dict(fp,path=str(fixpath)))
    index=json.loads(read(pins[next(p for p in pins if p.name=='source_index527.json')]))
    mark('exact_three_source_scope_matches_catalog',set(SOURCES)=={x['source_id'] for x in index['rows']
        if x['family'] in ('HISTORY2','BETA1')})
    origin=SourceFileLoader.get_code

    def pinned(loader,name):
        p=Path(loader.path).resolve()
        return compile(runtime[p],str(p),'exec') if p in runtime else origin(loader,name)

    SourceFileLoader.get_code=pinned
    try:
        spec=util.spec_from_file_location('c67_a64',fixpath)
        a=util.module_from_spec(spec)
        spec.loader.exec_module(a)
        a.history_module()
        a.beta_module()
    finally:
        SourceFileLoader.get_code=origin
    return a


def slot(s):
    code=s.replace('-','')
    return int(code[:4])*12+int(code[4:])-1


def month(n):
    y,m=divmod(n,12)
    return f'{y:04d}-{m+1:02d}'


def signal(n,hr=20):
    return f'{month(n+1)}-03T{hr:02d}:00:00+00:00'


def ts(day,hr=17):
    return f'{day}T{hr:02d}:00:00+00:00'


def fiscal(i,y):
    r=y-1985
    base=94+8*i
    log_rdi=2+i+r+(i*r+r*r)%4
    exponent=12+(i%5+1)*r*(r+1)//2+(i*r*r+3*r)%17
    return dict(revenue=base,rnd=base*(2**log_rdi-1),revenueusd=2**exponent)


def fact(sid,i,y):
    t=f'{y}-06-12'
    return dict(security_id=sid,entity_id=f'ARTIFICIAL_ENTITY:C67_{i}',dimension='ARY',
      reportperiod=f'{y}-03-31',fiscalperiod=f'{y}-FY',currency='USD',revision=0,known_at=ts(t),
      assumed_available_at=ts(t),filing_day=t,locator=f'{sid}:C67:{y}:v0',
      actual_published_at=None,actual_available_at=None,
      cells={k:dict(value=str(v),role=ROLES[k],state='VALID',unit='CURRENCY_AMOUNT',currency='USD',scale_power10=0)
             for k,v in fiscal(i,y).items()})


def market(n,i):
    mo=month(n)
    power=1+(i*i+2*i)%4
    threshold=-F(1,64 if i%2 else 32)
    values=[float(threshold*2**power),float(threshold)]+[float(F(j-2,512)) for j in range(19)]+[None]
    rows=[]
    for k,v in enumerate(values):
        d=f'{mo}-{4+k//len(IDS):02d}'
        rows.append(dict(security_id=IDS[k%len(IDS)],session_date=d,price_index_return=v,
            return_status=0 if v is not None else 2,field_issue_mask=0,assumed_available_at=ts(d),
            actual_published_at=None,actual_available_at=None,v16_bucket=3,v16_file_ordinal=i*22+k))
    return dict(month=mo,complete=True,native_ids=IDS[:],census=[[r['session_date'],r['security_id']] for r in rows],rows=rows),power


def fixture(a):
    annual={sid:dict(complete=True,entity_id=f'ARTIFICIAL_ENTITY:C67_{i}',
        facts=[fact(sid,i,y) for y in range(1996,2024)]) for i,sid in enumerate(IDS)}
    requested=[slot(p) for p in PERIODS]
    need={v-12*j for v in requested for j in range(7)}
    need.add(slot('202309'))
    nodes=[]
    for j in sorted(need):
        y,mo=divmod(j,12)
        # A newer member enters selected historical model pools, independently
        # of the two requested output classes.
        pool=[s for k,s in enumerate(IDS) if k!=(y+mo)%7]
        nodes.append(dict(period_id=month(j).replace('-',''),model_at=signal(j),asof_at=signal(j),
                          pool=dict(complete=True,known_at=signal(j,19),members=pool)))
    schedules=[dict(period_id=p,signal_available_at=signal(v,21),output_members=OUTPUT[:])
               for p,v in zip(PERIODS,requested)]
    target=[dict(period_id=p,complete=True,known_at=signal(v,19),members=IDS[:])
            for p,v in zip(PERIODS,requested)]
    start=slot('200501')
    references,calendar=[],[]
    histories={p:[] for p in OUTPUT}
    for i,j in enumerate(range(start,requested[-1]+1)):
        ref,e=market(j,i)
        references.append(ref)
        calendar.append(dict(session_date=f'{month(j+1)}-03',close=signal(j)))
        for k,p in enumerate(OUTPUT):
            y=(F(3,64)+F(e,128)+F((i%11)-5,2048)) if k==0 else (-F(1,16)+F(e,64)+F((i%7)-3,1024))
            exclude=k==1 and requested[-1]-119<=j<requested[-1]-71
            histories[p].append(dict(month=month(j),monthly_price_index_return_last_observed=None if exclude else float(y),
                monthly_return_status=3 if exclude else 0,endpoint_field_issue_mask=0,
                assumed_available_at=ts(month(j)+'-25'),actual_available_at=None,actual_published_at=None,
                v16_bucket=10+k,v16_file_ordinal=i))
    return dict(origin='ARTIFICIAL',version=a.VERSION,annual_histories=annual, annual_notices={p:[] for p in IDS},
                history_nodes=nodes,output_pools=target,beta_targets=histories,beta_reference_native_ids=IDS[:],
                beta_reference_months=references,calendar=calendar), schedules


def annual_calendar_year(p):
    n=slot(p)
    y,m=divmod(n,12)
    return y if m>=8 else y-1


def rank5(supply,p,sid):
    nodes={n['period_id']:n for n in supply['history_nodes']}
    evidence=[]
    for i in range(1,6):
        node=nodes[month(slot(p)-i*12).replace('-','')]
        y=annual_calendar_year(node['period_id'])
        values={k:F(fiscal(IDS.index(k),y)['revenueusd'],fiscal(IDS.index(k),y-1)['revenueusd']) for k in node['pool']['members']}
        order=sorted(values,key=lambda s:(-values[s],int(s.split(':')[1])))
        evidence.append(order.index(sid)+1)
    return evidence,sum((F(w*v,15) for w,v in zip((5,4,3,2,1),evidence)),F(0))


def rd_oracle(p,sid):
    n=IDS.index(sid)
    t=annual_calendar_year(p)
    with localcontext() as c:
        c.prec=120
        c.rounding=ROUND_HALF_EVEN
        result=[]
        for lag in range(1,6):
            pairs=[]
            for year in range(t-7,t+1):
                xrow=fiscal(n,year-lag)
                x=(1+D(xrow['rnd'])/D(xrow['revenue'])).ln()
                y=D(fiscal(n,year)['revenueusd']).ln()-D(fiscal(n,year-1)['revenueusd']).ln()
                pairs.append((x,y))
            # Pair differences eliminate the intercept without using the worker's
            # centering or QR code.
            dx=[(b[0]-a[0],b[1]-a[1]) for i,a in enumerate(pairs) for b in pairs[i+1:]]
            result.append(sum(x*y for x,y in dx)/sum(x*x for x,y in dx))
        return sum(result)/5


def beta_oracle(supply,p,sid):
    ref={r['month']:r for r in supply['beta_reference_months']}
    tail={}
    win=sorted((r for r in supply['beta_targets'][sid] if slot(r['month'])<=slot(p)),key=lambda r:r['month'])[-120:]
    pairs=[]
    with localcontext() as ctx:
        ctx.prec=115
        ctx.rounding=ROUND_HALF_EVEN
        for r in win:
            m=r['month']
            xs=sorted(F(z['price_index_return']) for z in ref[m]['rows'] if z['return_status']==0)
            cutoff=xs[(len(xs)-1)//20]
            inner=[v/cutoff for v in xs if v<=cutoff]
            out=sum((D(v.numerator)/D(v.denominator)).ln() for v in inner)/len(inner)
            tail[m]={'float_x':float(out),'cutoff':float(cutoff),'tail_rows':len(inner),'n':len(xs),'total':len(ref[m]['rows'])}
            if r['monthly_return_status']==0:
                pairs.append((F(float(out)),F(r['monthly_price_index_return_last_observed'])))
    n=len(pairs)
    if n<72:return n,None,None,win,tail
    mx=sum(x for x,y in pairs)/n
    my=sum(y for x,y in pairs)/n
    beta=sum((x-mx)*(y-my) for x,y in pairs)/sum((x-mx)**2 for x,y in pairs)
    return n,beta,my-beta*mx,win,tail


def key(r):
    return r['source_id'],r['period_id'],r['security_id']


def mapped(xs):
    return {key(r):r for r in xs}


def run():
    a=boot()
    supply,schedules=fixture(a)
    prepared=a.Prepared(supply)
    output=prepared.calculate(schedules)
    actual=mapped(output)
    keyset={(s,p,i) for s in SOURCES for p in PERIODS for i in OUTPUT}
    mark('all_12_expected_three_sources_two_dates_two_new_ids',len(output)==len(actual)==12 and actual.keys()==keyset)
    counts=Counter(r['value_status'] for r in output)
    time_order=[]
    for r in output:
        s,p,sid=key(r)
        ask=next(q for q in schedules if q['period_id']==p)
        correct=(r['raw_value'] is not None and type(r['raw_value']) is (float if s==BETA else D)
            and r['value_kind']==('float64' if s==BETA else 'decimal80_text') and r['unit_basis']==UNITS[s]
            and r['source_version']=='9f053398c4995651d822e90d81526d0644c6f3e5' and r['project_version']==VERSIONS[s]
            and r['actual_published_at'] is None and r['actual_available_at'] is None and
            r['signal_available_at']==ask['signal_available_at'] and
            r['latest_input_available_at']==signal(slot(p)) and r['origin']=='ARTIFICIAL'
            and r['test_only'] is True)
        if not correct:time_order.append(dict(key=key(r),latest=r['latest_input_available_at'],status=r['value_status'],reason=r['reason']))
    mark('full_baseline_units_kinds_versions_clocks',not time_order and counts=={'FINITE':12},time_order)
    evidence={}
    for p in PERIODS:
        for sid in OUTPUT:
            rev=actual[MEAN,p,sid]
            rs,value=rank5(supply,p,sid)
            with localcontext() as c:
                c.prec=80;c.rounding=ROUND_HALF_EVEN
                correct_value=D(value.numerator)/D(value.denominator)
            rankloc={f'{k}:C67:{y}:v0:revenueusd' for node in rev['diagnostic']['rank_nodes']
                for k in next(m['pool']['members'] for m in supply['history_nodes'] if m['period_id']==node)
                for y in (annual_calendar_year(node),annual_calendar_year(node)-1)}
            carrier={f'{sid}:C67:{annual_calendar_year(p)}:v0:{f}' for f in ROLES}
            mark(f'five_own_date_growth_ordinals_and_exact_input_locators:{p}:{sid}',
              rev['raw_exact_rational_diagnostic']==value and rev['raw_value']==correct_value and
              rev['diagnostic']['ranks']==rs and set(rev['input_locators'])==rankloc|carrier,
              {'expected':str(value),'actual':str(rev['raw_value']),'rank_waterfall':rs,'expected_locators':len(rankloc|carrier)})
            rd=actual[RD,p,sid]
            year=annual_calendar_year(p)
            cohort=f'{year}09'
            eligible=next(z['pool']['members'] for z in supply['history_nodes'] if z['period_id']==cohort)
            pct=[sorted(F(fiscal(IDS.index(k),year)['rnd'],fiscal(IDS.index(k),year)['revenue']) for k in eligible)]
            values=pct[0]
            position=F(2*(len(values)-1),3)
            i=position.numerator//position.denominator
            lower=values[i]+(values[min(i+1,len(values)-1)]-values[i])*(position-i)
            target_ratio=F(fiscal(IDS.index(sid),year)['rnd'],fiscal(IDS.index(sid),year)['revenue'])
            expectation=rd_oracle(p,sid)
            with localcontext() as c:
                c.prec=120
                err=None if rd['raw_value'] is None else abs(expectation-rd['raw_value'])
            used_cohort={f'{k}:C67:{year}:v0:{f}' for k in eligible for f in ('revenue','rnd')}
            target_sales={f'{sid}:C67:{y}:v0:revenueusd' for y in range(year-8,year+1)}
            age=slot(p)-slot(f'{year}03')
            mark(f'RD_tercile_8yr_intercept_6_to_17_carry:{p}:{sid}',
                target_ratio>lower and rd['diagnostic']['rd_intensity_tercile']==3 and
                rd['diagnostic']['annual_cohort']==cohort and 6<=age<=17 and
                err is not None and err<=D('1e-60') and used_cohort|target_sales<=set(rd['input_locators']),
                dict(error=str(err),expected=str(expectation),actual=str(rd['raw_value']),carry_months=age,cohort=cohort))
            b=actual[BETA,p,sid]
            n,beta,alpha,win,tails=beta_oracle(supply,p,sid)
            expectref={m:['ARTIFICIAL:beta-ref:'+str(z['v16_bucket'])+':'+str(z['v16_file_ordinal'])
                for z in next(ref['rows'] for ref in supply['beta_reference_months'] if ref['month']==m)] for m in tails}
            observed=b['diagnostic']
            tail_checks=all(x['population_rows']==tails[x['month']]['total'] and x['valid_rows']==tails[x['month']]['n']
                and x['tail_rows']==tails[x['month']]['tail_rows'] and x['threshold']==tails[x['month']]['cutoff']
                and x['input_locators']==expectref[x['month']] and x['reference_clock']==signal(slot(x['month']))
                for x in observed['reference_census'])
            loc=[f"ARTIFICIAL:beta-target:{r['v16_bucket']}:{r['v16_file_ordinal']}" for r in win]
            mark(f'Beta_own_quality_tail_120_then_pairs_exact_intercept:{p}:{sid}',
                 n==(120 if sid==OUTPUT[0] else 79 if p==PERIODS[0] else 72) and observed['pairs']==n and observed['observed_rows']==120
                 and beta==b['raw_exact_rational_diagnostic'] and b['raw_value']==float(beta)
                 and observed['intercept']==float(alpha) and b['input_locators']==loc and len(tails)==120
                 and len(observed['reference_census'])==120 and tail_checks,
                 dict(expected=float(beta) if beta is not None else None,actual=b['raw_value'],
                      pairs=n,rows=len(win),independent_tail_months=len(tails)))
            evidence[sid,p]=(len(rankloc),len(used_cohort),n)
    reversed_schedules=[dict(q,output_members=q['output_members'][::-1]) for q in schedules[::-1]]
    mark('reversed_output_period_and_source_order_all_12_same',mapped(prepared.calculate(reversed_schedules,SOURCES[::-1]))==actual)
    shards=[]
    for q in schedules:
        for s in SOURCES:
            for i in OUTPUT:shards+=prepared.calculate([dict(q,output_members=[i])],[s])
    mark('12_shards_by_source_period_and_security_keep_full_reference',mapped(shards)==actual and len(shards)==12)
    mark('two_output_ids_do_not_define_the_rank_and_tail_domains',
         all(x['input_locators'] for x in output) and len(prepared.namespace)==11 and
         all(len(s['pool']['members'])>len(OUTPUT) for s in supply['history_nodes']))

    def call(data,p,s,one=None):
        q=next(q for q in schedules if q['period_id']==p)
        members=q['output_members'] if one is None else [one]
        return a.Prepared(data).calculate([dict(q,output_members=members)],[s])

    def clone_revision(data,sid,yr,known,*,state='VALID',assumed='same',value=None):
        ref=next(x for x in data['annual_histories'][sid]['facts'] if x['fiscalperiod']==f'{yr}-FY' and x['revision']==0)
        edit=deepcopy(ref)
        edit.update(revision=1,known_at=ts(known), filing_day=known,
                    assumed_available_at=ts(known) if assumed=='same' else assumed,locator=f'{sid}:C67:{yr}:v1')
        edit['cells']['revenueusd']['state']=state
        if value is not None:edit['cells']['revenueusd']['value']=str(value)
        data['annual_histories'][sid]['facts'].append(edit)
        return edit['locator']+':revenueusd'

    early,late=PERIODS
    future=deepcopy(supply)
    clone_revision(future,OUTPUT[0],2015,'2025-12-10',value=10**100)
    idx=slot(late)+1
    extra,_=market(idx,len(future['calendar']))
    extra['complete']=False
    future['beta_reference_months'].append(extra)
    future['calendar'].append(dict(session_date=f'{month(idx+1)}-03',close=signal(idx)))
    future['beta_targets'][OUTPUT[0]].append(dict(future['beta_targets'][OUTPUT[0]][-1],month=month(idx)))
    mark('future_append_cannot_rewrite_all_prior_output_fields',mapped(a.Prepared(future).calculate(schedules))==actual)

    corrupt=deepcopy(supply)
    revised=clone_revision(corrupt,OUTPUT[0],2016,'2016-08-26',state='UNKNOWN')
    r=call(corrupt,early,MEAN)
    mark('known_bad_latest_in_own_rank_node_does_not_fall_back',
       all(z['value_status']=='HELD' and z['reason']=='HELD_UNKNOWN_RANK_DISTRIBUTION' and
           revised in z['input_locators'] for z in r),[z['reason'] for z in r])
    uncertain=deepcopy(supply)
    clone_revision(uncertain,OUTPUT[0],2023,'2023-08-29',assumed=None)
    r=call(uncertain,late,RD,OUTPUT[0])[0]
    mark('known_new_vintage_with_unknown_assumed_clock_unusable',
         r['value_status']=='HELD' and r['reason']=='HELD_SOURCE_TIMING_UNRESOLVED',r['reason'])

    note=deepcopy(supply)
    locator=OUTPUT[0]+':C67:nonreliance'
    entry=dict(filing_date='2024-02-27',known_at=ts('2024-03-01'),actual_published_at=None,
               field_scope='UNKNOWN',locator=locator)
    note['annual_notices'][OUTPUT[0]].append(entry)
    r=call(note,late,RD)
    mark('known_post_cohort_notice_holds_only_affected_carried_output',r[0]['value_status']=='HELD' and
         r[0]['reason']=='HELD_CURRENT_NONRELIANCE_SCOPE_OF_CARRIED_INPUT' and locator in r[0]['input_locators'] and
         r[1]==actual[RD,late,OUTPUT[1]] and mapped(call(note,early,RD))==
         {k:v for k,v in actual.items() if k[:2]==(RD,early)},r[0]['reason'])
    late_note=deepcopy(note)
    late_note['annual_notices'][OUTPUT[0]][0]['known_at']=ts('2024-05-04')
    mark('notice_after_signal_does_not_erase_earlier_finite',
         mapped(call(late_note,late,RD))=={k:v for k,v in actual.items() if k[:2]==(RD,late)})

    omitted=deepcopy(supply)
    node=next(n for n in omitted['history_nodes'] if n['period_id']=='201609')
    node['pool']['complete']=False
    r=call(omitted,early,MEAN)
    mark('historical_reference_scope_incomplete_holds_all_ordinals',all(
        x['value_status']=='HELD' and x['reason']=='HELD_INCOMPLETE_REFERENCE_POOL' for x in r))
    missing_ref=deepcopy(supply)
    missing_ref['beta_reference_months'][-1]['rows'].pop()
    r=call(missing_ref,late,BETA)
    mark('non_output_reference_market_row_missing_holds_both_Betas',all(
        x['value_status']=='HELD' and x['diagnostic']['reference_census'][-1]['status']=='HELD_INCOMPLETE_REFERENCE_POOL' for x in r))

    lower_pairs=deepcopy(supply)
    same=lower_pairs['beta_targets'][OUTPUT[1]]
    same[-1].update(monthly_price_index_return_last_observed=None,monthly_return_status=3)
    one=call(lower_pairs,late,BETA,OUTPUT[1])[0]
    mark('71_pairs_stays_NULL_and_excluded_positions_not_backfilled',
        one['reason']=='NATIVE_LT72_VALID_PAIRS' and one['value_status']=='SOURCE_NULL' and one['raw_value'] is None
        and one['diagnostic']['pairs']==71 and one['diagnostic']['observed_rows']==120
        and one['input_locators']==actual[BETA,late,OUTPUT[1]]['input_locators']
        and one['diagnostic']['window_details'][-1]['y_state']=='KNOWN_EXCLUDED',
        dict(observed=one['diagnostic']['observed_rows'],pairs=one['diagnostic']['pairs'],first=one['diagnostic']['window_details'][0]))
    outside=deepcopy(supply)
    outside['beta_targets'][OUTPUT[1]][-121]['monthly_return_status']=999
    mark('unknown_observation_before_last120_does_not_poison_window',
         call(outside,late,BETA,OUTPUT[1])[0]==actual[BETA,late,OUTPUT[1]])
    outside['beta_targets'][OUTPUT[1]][-120]['monthly_return_status']=999
    r=call(outside,late,BETA,OUTPUT[1])[0]
    mark('unknown_enum_inside_observed_window_is_HELD_not_pair_drop',r['value_status']=='HELD'
          and r['diagnostic']['window_details'][0]['y_reason']=='UNKNOWN_RETURN_ENUM',r['reason'])
    zero=deepcopy(supply)
    for r in zero['beta_targets'][OUTPUT[0]]:
        r['monthly_price_index_return_last_observed']=0.125
    b=call(zero,late,BETA,OUTPUT[0])[0]
    mark('finite_zero_slope_retains_float_and_exact_zero',b['value_status']=='FINITE' and type(b['raw_value']) is float
         and b['raw_value']==0. and b['raw_exact_rational_diagnostic']==F(0) and b['diagnostic']['intercept']==0.125)
    zero_sales=deepcopy(supply)
    for r in zero_sales['annual_histories'][OUTPUT[0]]['facts']:
        r['cells']['revenueusd']['value']='200'
    rd=call(zero_sales,late,RD,OUTPUT[0])[0]
    mark('constant_sales_yields_finite_Decimal_zero_RD',rd['value_status']=='FINITE' and type(rd['raw_value']) is D and rd['raw_value']==0)

    # A lag-carrier snapshot supplied out of chronological order must not
    # admit a denominator revision posted after the historical rank date.
    impossible=deepcopy(supply)
    old_node=next(z for z in impossible['history_nodes'] if z['period_id']=='201509')
    now_node=next(z for z in impossible['history_nodes'] if z['period_id']=='201609')
    old_node['asof_at']=ts('2016-11-10')
    revloc=clone_revision(impossible,OUTPUT[0],2015,'2016-11-07',value=10**500)
    try:
        time_travel=call(impossible,early,MEAN,OUTPUT[0])[0]
    except ValueError as e:
        mark('lag_asof_after_own_rank_clock_cannot_change_ordinal',
             any(s in str(e).upper() for s in ('CLOCK','ASOF','CHRONOLOG')),{'rejected':str(e)})
    else:
        base=actual[MEAN,early,OUTPUT[0]]
        mark('lag_asof_after_own_rank_clock_cannot_change_ordinal',
             time_travel['value_status']=='HELD' or (time_travel['raw_value']==base['raw_value'] and revloc not in time_travel['input_locators']),
             dict(baseline=str(base['raw_value']),actual=str(time_travel['raw_value']),
                 state=time_travel['value_status'],historical_node_asof=now_node['asof_at'],
                 denominator_snapshot_asof=old_node['asof_at'],contaminating_locator=revloc,
                 locator_consumed=revloc in time_travel['input_locators']))
    reject('REAL_origin_rejected',lambda:a.Prepared(dict(supply,origin='REAL')),'ARTIFICIAL_SUPPLY_VERSION_REQUIRED')
    DETAIL.update(keys=len(actual),counts=dict(counts),periods=list(PERIODS),output_ids=OUTPUT[:],reference_classes=len(IDS),
         reference_months=len(supply['beta_reference_months']),baseline_answers=12,real_prices_financials_old_values_labels_effects=0)
    return output


def encode(value):
    if isinstance(value,D):return {'decimal':str(value)}
    if isinstance(value,F):return {'rational':str(value)}
    raise TypeError(type(value).__name__)


def save(name,obj):
    path=H/(os.environ.get('C67_ATTEMPT','')+name)
    if path.suffix=='.gz':
        with gzip.open(path,'xt',encoding='utf-8') as f:json.dump(obj,f,default=encode,allow_nan=False)
    else:
        with path.open('x') as f:json.dump(obj,f,default=encode,allow_nan=False,ensure_ascii=False,indent=2)


if __name__=='__main__':
    start=time.monotonic()
    print(json.dumps(dict(stage='START',pid=os.getpid())),flush=True)
    try:save('artificial_results.json.gz',run())
    except Exception:DETAIL['exception']=traceback.format_exc()
    rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)
    failures=[k for k,x in CHECKS.items() if not x['ok']]
    code=2 if failures or 'exception' in DETAIL or rss>2**30 else 0
    result=dict(status='ISSUES' if code else 'PASS_LIMITED_ARTIFICIAL',pid=os.getpid(),exit=code,checks=len(CHECKS),failed=failures,
         wall_s=time.monotonic()-start,peak_rss_bytes=rss,control_bytes=TOTAL,details=DETAIL)
    save('result.json',result)
    save('checks.json',CHECKS)
    save('read_ledger.json',READS)
    print(json.dumps(result,ensure_ascii=False),flush=True)
    sys.exit(code)
