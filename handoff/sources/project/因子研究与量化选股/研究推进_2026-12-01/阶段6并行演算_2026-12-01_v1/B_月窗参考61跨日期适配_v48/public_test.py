from collections import Counter
from copy import deepcopy
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from fractions import Fraction
import json
import math
import os
from pathlib import Path
import resource
import sys

from scoped import API,FIELDS,RF_VINTAGE,hash_object

H=Path(__file__).resolve().parent
BOARD=H.parents[2]
pins=json.loads((H/'public_pins.json').read_bytes())
allow=set(Path(r['path']) for r in pins.values())
runtime=H.parent.parent/'阶段5顺序数据验收/B_全局清洗底座/engine_comparison_v1/runtime'
opens=Counter()
def observe(event,args):
    if event!='open' or not isinstance(args[0],(str,bytes,os.PathLike)):
        return
    path=Path(os.fsdecode(args[0]))
    if not path.is_absolute():
        path=Path.cwd()/path
    if path.is_relative_to(BOARD) and not path.is_relative_to(H):
        if path not in allow and not path.is_relative_to(runtime):
            raise AssertionError('NONPUBLIC_PROJECT_OPEN:'+str(path))
        if path in allow:
            opens[str(path)]+=1
sys.addaudithook(observe)
API61=API()
checks=[]
def ck(name,valid):
    if not valid:
        raise AssertionError(name)
    checks.append(name)

def rejected(name,fn,detail):
    try:
        fn()
    except (TypeError,ValueError) as e:
        ck(name,detail in str(e))
    else:
        raise AssertionError(name)

def close(d):
    return datetime.combine(d,datetime.min.time(),timezone.utc)+timedelta(hours=21)

def tick(v):
    return v.isoformat()

def fixture(last='2023-02-02'):
    d=date(2021,8,31)
    dates=[]
    while d<=date.fromisoformat(last):
        if d.weekday()<5:
            dates.append(d)
        d+=timedelta(days=1)
    ss=[dict(date=d.isoformat(),close_at=tick(close(d)),
             input_ready_at=tick(close(dates[i+1] if i+1<len(dates) else d+timedelta(days=1))))
        for i,d in enumerate(dates)]
    ids=['ARTIFICIAL:NEW_A','ARTIFICIAL:NEW_B']
    rows=[];ff=[];months={}
    for i,s in enumerate(ss):
        d=s['date']
        mo=d[:7].replace('-','')
        if i and ss[i-1]['date'][:7]!=d[:7]:
            months[ss[i-1]['date'][:7].replace('-','')]=s['close_at']
        for j,p in enumerate(ids):
            v=64.+i/8+j*2+(i%7)/16
            rows.append(dict(origin='ARTIFICIAL',security_id=p,date=d,present=True,
                             values=dict(close=v,closeadj=v*1.0625,closeunadj=v*2,
                                         high=v+2+(i%3)/8,low=v-2,volume=4096.+i*3),
                             quality=dict.fromkeys(FIELDS,True),field_issue_mask=0,
                             locator=f'ARTIFICIAL:ROW:{p}:{d}',assumed_available_at=s['input_ready_at'],
                             actual_available_at=None,actual_published_at=None))
    for s in ss:
        d=s['date'];at=months.get(d[:7].replace('-',''))
        ff.append(dict(date=d,state='KNOWN',market_nonmissing=True,assumed_available_at=at,locator='ARTIFICIAL:FF3:'+d))
    rf=[dict(month=m,state='VALID',value=Decimal('0.1234567890123456789012345678901234567890'),
             assumed_available_at=at,locator='ARTIFICIAL:RF:'+m) for m,at in months.items()]
    rr=API61.code.rf
    return dict(origin='ARTIFICIAL',snapshot='ARTIFICIAL_B48_NONCONSTANT_V1',calendar_id='ARTIFICIAL_WEEKDAYS_NOT_XNAS',
                ids=ids,sessions=ss,rows=rows,units=dict(FIELDS),reference=dict(identity='ARTIFICIAL_RF_FIXTURE',
                vintage=RF_VINTAGE,ff3=dict(family='FF3',route_id=rr.MASK_ROUTE,value_kind='BOOL_DATE_VALIDITY_ONLY',rows=ff),
                rf=dict(route_id=rr.RF_ROUTE,frequency='monthly',unit='PERCENT_PER_MONTH',rows=rf)))

def ks(row):
    return row['source_id'],row['security_id'],row['period_id'],row['component_id']

def indexed(rows):
    return {ks(r):r for r in rows}

def comparable(row):
    # The manifests must change for separately supplied data. Compare result
    # semantics, bit-exact float, dependencies, state, and clocks independently.
    return {k:v for k,v in row.items() if k not in {'input_manifest_hash','prepared_context_hash','reference_manifest_hash'}}

packet=fixture()
prep=API61.prepare(packet)
schedules=[dict(period_id='202211',observation_endpoint='2022-11-30',score_at='2022-12-01T21:00:00+00:00',output_ids=[packet['ids'][0]]),
           dict(period_id='202301',observation_endpoint='2023-01-31',score_at='2023-02-01T21:00:00+00:00',output_ids=[packet['ids'][1]])]
scope=API61.bind(prep,schedules)
rows=API61.calculate(prep,scope)
out=indexed(rows)
ck('two_endpoints_full_61_exact_122_unique_keys',len(out)==len(rows)==122 and out.keys()=={tuple(k) for k in scope['expected_keys']})
ck('actual_clocks_null_all_assumed_clock_no_future',all(r['actual_available_at'] is None and r['actual_published_at'] is None and (r['latest_input_available_at'] is None or r['latest_input_available_at']<=r['signal_available_at']) for r in rows))
ck('float64_or_exact_null_with_declared_kind',all(r['raw_kind']=='float64' and (r['raw_value'] is None or type(r['raw_value'])is float) and r['score'] is None for r in rows))
ck('native_HL_prefix_built_once_per_id_all_3_sources',prep.hl_calls==2 and len(prep.hl_daily)==2)
ck('RF_distinct_gates_reused_across_five_sources',len(prep._rf.gate_cache)==6)
ck('month_season_short_history_NULL_and_fixed_denominator',out['JKP153:seas_16_20an',packet['ids'][0],'202211','raw']['state']=='SOURCE_NULL')
for q in schedules:
    p=q['output_ids'][0];m=q['period_id']
    source=prep.raw[p,q['observation_endpoint']]
    price=out['OSAP:2026.10:Price',p,m,'raw']
    ck('same_day_nominal_log:'+m,price['raw_value']==math.log(source['closeunadj']))
    hi=out['OSAP:2026.10:High52',p,m,'raw']
    ck('High52_split_ratio_and_versions:'+m,hi['raw_value']==1.0 and hi['unit_basis']=='DIMENSIONLESS_PRICE_RATIO'
       and hi['native_component_project_version']=='OSAP_HIGH52_ALREADY_SPLIT_ADJUSTED_P'
       and hi['project_version']=='HIGH52_REGISTERED_ADJUSTED_P_SUBEXPRESSION_FIXEDCASE_v1')
    # D29 OSAP Mom6m source definition ends at t-1 and starts at t-6.
    mn=API61.code.month.month_number(q['observation_endpoint'][:7]);ms=API61.code.month.month_string
    a=prep.raw[p,prep.ends[ms(mn-1)]]['closeadj']
    b=prep.raw[p,prep.ends[ms(mn-6)]]['closeadj']
    actual=out['OSAP:2026.10:Mom6m',p,m,'raw']['raw_value']
    ck('OSAP_Mom6_exact_literal_endpoints:'+m,abs(actual-float(Fraction(a)/Fraction(b)-1))<1e-14)
    dates=[i for i,d in enumerate(prep.days) if d.startswith(q['observation_endpoint'][:7])]
    daily=[Fraction(prep.raw[p,prep.days[i]]['closeadj'])/Fraction(prep.raw[p,prep.days[i-1]]['closeadj'])-1 for i in dates]
    rr=out['JKP153:rmax1_21d',p,m,'raw']
    ck('RF_mask_and_rmax_literal:'+m,abs(rr['raw_value']-float(max(daily)))<1e-14 and rr['reference_vintage']==RF_VINTAGE and rr['research_use_not_before']==q['score_at'])
    # Reference implementation comparison only for equivalence of the HL split.
    hl=API61.code.hl
    inp=[{k:r[k] for k in ('date','high','low','close','volume')} for r in prep.daily[p] if r['date']<=q['observation_endpoint']]
    raw=out['JKP-EXT251:rvolhl_21d',p,m,'raw']['raw_value']
    ck('HL_split_equals_original_component:'+m,raw.hex()==hl.cs_hl(inp,q['observation_endpoint'][:7])['sigma'].hex())
ck('rf_exact_decimal_stays_in_input_binding',prep.reference['rf']['rows'][0]['value'].as_tuple()==packet['reference']['rf']['rows'][0]['value'].as_tuple()
   and prep._rf.rf['202108']['value'].hex()==float(packet['reference']['rf']['rows'][0]['value']).hex())
chunks={}
for q in reversed(schedules):
    for source_chunk in (list(API61.reference_ids), list(reversed(API61.month_ids))):
        chunks.update(indexed(API61.calculate(prep,API61.bind(prep,[q],source_chunk))))
ck('period_and_source_chunks_bitwise_full_rows_equal',hash_object([chunks[k] for k in sorted(chunks)])==hash_object([out[k] for k in sorted(out)]))
ck('shared_HL_prefix_remains_once_after_chunks',prep.hl_calls==2)
same=deepcopy(schedules);same[1]['output_ids']=same[0]['output_ids']
fresh=API61.prepare(packet)
same_rows=API61.calculate(fresh,API61.bind(fresh,same,['JKP-EXT251:rvolhl_21d']))
ck('one_id_two_endpoints_share_HL_prefix',len(same_rows)==2 and fresh.hl_calls==1)
ck('HL_prefix_cutoff_matches_last_requested_endpoint',fresh.hl_daily[same[0]['output_ids'][0]][0]=='2023-01-31')
extra=API61.prepare(fixture('2023-03-02'))
historical=API61.calculate(extra,API61.bind(extra,schedules))
ck('appending_future_inputs_changes_binding_not_prior_result_dependency',extra.input_hash!=prep.input_hash and all(hash_object(comparable(r))==hash_object(comparable(out[ks(r)])) for r in historical))
bad=deepcopy(packet)
bad['reference']['rf']['rows']=[r for r in bad['reference']['rf']['rows'] if r['month']!='202211']
missing=API61.prepare(bad)
one=['JKP153:rmax1_21d']
nullrf=API61.calculate(missing,API61.bind(missing,schedules[:1],one))[0]
ck('missing_RF_is_HELD',nullrf['state']=='HELD' and nullrf['raw_value'] is None and any('RF:2022-11' in x for x in nullrf['held_reasons']))
bad=deepcopy(packet)
target=next(r for r in bad['rows'] if r['security_id']==packet['ids'][0] and r['date']=='2022-11-30')
target['assumed_available_at']='2022-12-02T21:00:00+00:00'
later=API61.prepare(bad)
price=API61.calculate(later,API61.bind(later,schedules[:1],['OSAP:2026.10:Price']))[0]
ck('future_price_HELD_clock_preserved_as_rejected',price['state']=='HELD' and price['raw_value'] is None and price['latest_input_available_at'] is None and price['rejected_future_dependency_clock']==target['assumed_available_at'])
wrong=deepcopy(scope);wrong['expected_keys'].pop()
rejected('bad_expected_keys',lambda:API61.calculate(prep,wrong),'EXACT_SCOPE')
wrong=deepcopy(scope);wrong['reference_manifest_hash']='0'*64
rejected('bad_reference_manifest',lambda:API61.calculate(prep,wrong),'EXACT_SCOPE')
wrong=deepcopy(schedules);wrong[0]['observation_endpoint']='2022-11-29'
rejected('nonendpoint_no_relabelling',lambda:API61.bind(prep,wrong),'EXACT_COMPLETED')
wrong=deepcopy(schedules);wrong[0]['score_at']='2022-12-01T20:59:59+00:00'
rejected('one_second_early',lambda:API61.bind(prep,wrong),'BEFORE_ENDPOINT')
rejected('remaining_466_no_placeholder',lambda:API61.bind(prep,schedules,['TALIB::SMA']),'SELECTED_61')
wrong=deepcopy(packet);wrong['origin']='REAL'
rejected('explicit_REAL_UNAVAILABLE',lambda:API61.prepare(wrong),'EXACT_ARTIFICIAL')
wrong=deepcopy(packet);wrong['reference']['rf']['frequency']='daily'
rejected('wrong_reference_frequency',lambda:API61.prepare(wrong),'MONTHLY_PERCENT')
wrong=deepcopy(packet);wrong['units']['closeunadj']=FIELDS['close']
rejected('wrong_price_basis',lambda:API61.prepare(wrong),'EXACT_PRICE_VOLUME')
wrong=deepcopy(packet);wrong['rows'].pop()
rejected('cannot_drop_grid_slot',lambda:API61.prepare(wrong),'COMPLETE_EXPLICIT')
changed=prep.raw[packet['ids'][0],schedules[0]['observation_endpoint']]
original=changed['closeadj'];changed['closeadj']=999.
rejected('prepared_payload_mutation_detected',lambda:API61.calculate(prep,scope),'PREPARED_INPUT_MUTATED')
changed['closeadj']=original
ck('repaired_TEST_fixture_binding_exact',prep.current_binding()==scope['prepared_context_hash'])
# One artificial session per month tests the long seasonal calendar, not an
# assertion about XNAS's real number of sessions. Prices vary independently.
from calendar import monthrange
long=deepcopy(packet)
long['ids']=['ARTIFICIAL:LONG_NEW']
long['sessions']=[];long['rows']=[]
months=[(1999+i//12,1+i%12) for i in range(289)]
dates=[date(y,m,monthrange(y,m)[1]) for y,m in months]
for i,d in enumerate(dates):
    at=tick(close(dates[i+1] if i+1<len(dates) else d+timedelta(days=30)))
    long['sessions'].append(dict(date=str(d),close_at=tick(close(d)),input_ready_at=at))
    row=deepcopy(packet['rows'][0]);v=50.+i/2+(i%5)/8
    row.update(date=str(d),security_id=long['ids'][0],assumed_available_at=at,locator='ARTIFICIAL:LONG:'+str(d),
               values=dict(close=v,closeadj=v,closeunadj=v*2,high=v+1,low=v-1,volume=100.))
    long['rows'].append(row)
long['reference']['rf']['rows']=[];long['reference']['ff3']['rows']=[]
longp=API61.prepare(long)
q=dict(period_id='202212',observation_endpoint='2022-12-31',score_at='2023-01-31T21:00:00+00:00',output_ids=long['ids'])
sources=API61.code.month_plan['long11']
lr=API61.calculate(longp,API61.bind(longp,[q],sources))
ck('all_eleven_long_profiles_finite_for_new_ID_no_old_ALXN_gate',len(lr)==11 and all(r['state']=='FINITE' for r in lr))
far=next(r for r in lr if r['source_id']=='JKP153:seas_16_20an')
pars=API61.catalog[far['source_id']]['parameters']
i=dates.index(date(2022,12,31))
terms=[Fraction(long['rows'][i-lag]['values']['closeadj'])/Fraction(long['rows'][i-lag-1]['values']['closeadj'])-1 for lag in pars['annual_lags']]
ck('long_seasonal_independent_exact_Fraction_fixed_denominator',abs(far['raw_value']-float(sum(terms)/len(terms)))<1e-14)
ck('pinned_public_components_each_open_once',len(opens)==len(pins) and set(opens.values())=={1})
summary=dict(status='PASS_SCOPED_ARTIFICIAL_61',pid=os.getpid(),python=sys.executable,argv=sys.argv,
             expected_keys=122,actual_keys=len(rows),sources=len({r['source_id'] for r in rows}),
             scopes=schedules,counts=dict(Counter(r['state'] for r in rows)),
             families={f:dict(Counter(r['state'] for r in rows if API61.catalog[r['source_id']]['family']==f)) for f in ['MONTH56','REFERENCE5']},
             long_sources=len(lr),thread_pool=API61.code.rf.high_environment()[0].thread_pool_size(),
             checks=checks,ru_maxrss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
             public_pinned_bootstrap_files=len(API61.code.buffers),public_pinned_bootstrap_bytes=sum(map(len,API61.code.buffers.values())),
             native_HL_prefix_builds=prep.hl_calls,reference_time_gate_keys=len(prep._rf.gate_cache),
             numeric_kind_contract='all61 float64; Decimal RF percentage source value retained in input hash then frozen C46 float64 conversion',
             project_open_counts=dict(opens),real_body_reads=0,old_value_reads=0,effect_runs=0)
(H/'public_result.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2)+'\n')
(H/'public_scope.json').write_text(json.dumps(scope,ensure_ascii=False,indent=2)+'\n')
(H/'public_rows.json').write_text(json.dumps(rows,ensure_ascii=False,separators=(',',':'),allow_nan=False)+'\n')
print(json.dumps(summary,ensure_ascii=False))
