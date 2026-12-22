"""Exercise actual frozen kernels on only preregistered synthetic price shapes."""
from collections import Counter
from dataclasses import replace
from datetime import date, datetime, timedelta
from fractions import Fraction as F
from hashlib import sha256
from pathlib import Path
from zoneinfo import ZoneInfo
import json
import math
import os
import resource
import sys
import time
import traceback

import native_history as h

HERE = Path(__file__).resolve().parent
NUM = HERE.parent
PROJECT = NUM.parents[1]
IDS = (981001, 981002)
CORE = ('TALIB::EMA','TALIB::RSI','TALIB::STC')
CANDLE = ('TALIB::CDLHIKKAKE','TALIB::CDLHIKKAKEMOD')
HILBERT = ('TALIB::HT_DCPHASE','TALIB::HT_SINE','TALIB::HT_TRENDMODE','TALIB::MAMA')
ANCHORS = ('2010-01-29','2010-05-31')
PINS = {h.B56/'price_native.py',h.B56/'delivery_manifest.json',
        NUM/'A_PRICE265跨日期人工供给_v62'/'scoped.py',
        NUM/'A_PRICE265跨日期人工供给_v62'/'delivery_manifest.json'}
PINS.update(NUM/folder/'delivery_manifest.json' for folder in (
    'C_REAL价格265共享接入_v44','C_有限窗口135共享上下文_v39','C_蜡烛61共享上下文_v41',
    'B_递归77共享上下文_v28','D_REAL统一计算入口_v46',
    'B_最终计算组合入口候选_v46','B_正式范围八类最小适配审计_v47','C_横截面时序组合计算_v2'))
OPENS = []
CHECKS = {}
USED = 0
START = time.monotonic()


def observer(event, args):
    global USED
    if event not in {'open','ctypes.dlopen'} or not isinstance(args[0],(str,bytes,os.PathLike)):
        return
    path = Path(os.fsdecode(args[0])).resolve()
    if not path.is_relative_to(PROJECT) or path.is_relative_to(HERE):
        return
    forbidden = ('dependency_windows','artificial_outputs','typed_beta','incident','label','factor_rows')
    if path not in PINS or path.suffix not in {'.py','.json','.dylib','.c','.md','.so','.csv','.txt'} or any(
        word in path.name.lower() for word in forbidden
    ):
        raise RuntimeError(f'UNLISTED_PROJECT_READ: {path}')
    size = path.stat().st_size
    if USED+size>32*2**20:
        raise RuntimeError(f'CONTROL_READ_CAP: {USED}+{size}')
    USED += size
    OPENS.append(dict(path=str(path),logical_bytes=size,event=event))


def assert_check(name, ok, evidence=None):
    CHECKS[name] = dict(ok=bool(ok),evidence=evidence)
    assert ok, name


def reject(name, token, call):
    try:
        call()
    except ValueError as e:
        assert_check(name, token in str(e), str(e))
    else:
        assert_check(name,False,'unexpectedly accepted')


def at(day):
    hour = 13 if day.isoformat()=='2010-05-31' else 16
    return datetime(day.year,day.month,day.day,hour,tzinfo=ZoneInfo('America/New_York')).isoformat()


def axis(first='2009-08-03', last='2010-05-31'):
    d, last = map(date.fromisoformat,(first,last))
    days=[]
    while d<=last or not days or days[-1]<=last:
        if d.weekday()<5:
            days.append(d)
        d+=timedelta(days=1)
    return [dict(date=a.isoformat(),close_at=at(a),ready_at=at(b)) for a,b in zip(days,days[1:])]


def quote(pid,i,kind):
    if kind=='flat':
        close=80.0+pid%10
    elif kind=='affine':
        close=80+pid%10+i/8
    else:
        close=80+pid%10+i/16+((i*i+5*i+7*pid)%31)/16
    op = close+(i%7-3)/16
    return dict(open=op,high=max(op,close)+2.5,low=min(op,close)-2.25,close=close,
                closeadj=close*1.5,closeunadj=close*2,volume=float(250+((i*29+pid*7)%59)**2))


def fixture(api, pid, *, end='2010-05-31', start='2009-08-03', leading=None, kind='wavy',
            unknown=False, issue=None, pattern_days=None):
    cal = axis(start,end)
    leading = (0 if pid==IDS[0] else 18) if leading is None else leading
    idx = {c['date']:i for i,c in enumerate(cal)}
    pattern = {}
    if pattern_days:
        p=idx[pattern_days[0]]
        pattern = dict(zip(range(p-3,p+2), [
            (44,53,39,45),(44,52,42,42.25),(46,49,43,45),(45,48,41,44),(47,54,43,51)
        ]))
    observed,opens={},{}
    for i,c in enumerate(cal):
        if i<leading:
            continue
        day=date.fromisoformat(c['date'])
        if issue==('absent',i):
            continue
        q=quote(pid,i,kind)
        if i in pattern:
            o,hi,lo,cl=map(float,pattern[i])
            q.update(open=o,high=hi,low=lo,close=cl,closeadj=cl*1.5,closeunadj=cl*2)
        if c['date']>ANCHORS[-1]:
            q={k:v*32 for k,v in q.items()}
        ordinal=1_000_000*(pid-981000)+i
        if issue!=('open_unknown',i):
            opens[pid,day,ordinal]=q.pop('open')
        else:
            q.pop('open')
        ready=c['ready_at']
        if issue==('late',i):
            ready=(datetime.fromisoformat(ready)+timedelta(seconds=2)).isoformat()
        elif issue==('at_score',i):
            ready=(datetime.fromisoformat(ready)+timedelta(seconds=1)).isoformat()
        if issue==('no_clock',i):
            ready=None
        quality=dict.fromkeys(q,True)
        if issue==('bad',i):
            quality['close']=False
        observed_null=[]
        if issue==('null',i):
            q['close']=None
            observed_null=['close']
        observed[day]={'security_id':f'SHARADAR:{pid}','date':c['date'],'origin':api.base.FIXTURE,
                       'present':True,'actual_published_at':None,'actual_available_at':None,
                       'locator':f'SYNTHETIC_A61:P:1:{i}:{ordinal}','assumed_available_at':ready,
                       'values':q,'quality':quality,'observed_null':observed_null,'field_issue_mask':0}
    history=h.HistoryBoundary(pid,cal[0]['date'],min(observed).isoformat() if observed else None,
              h.UNKNOWN if unknown else h.BOUND,f'ARTIFICIAL:WEEKDAY_SNAPSHOT:{pid}')
    prov=dict(origin=api.base.FIXTURE,snapshot='B54_FIXTURE_B64_NO_HISTORICAL_QUOTES',
         calendar_id='B54_FIXTURE_B64_WEEKDAY_EARLY_CLOSE_FIXTURE',open_projection_sha='1'*64,base_supply_sha='2'*64)
    return cal,observed,opens,prov,history


def prepare(api,pid,parts):
    cal,observed,opens,prov,history=parts
    return api.prepare(pid,cal,observed,opens,provenance=prov,history=history)


def schedules(pid, parts, days, plus=1):
    cal={c['date']:c for c in parts[0]}
    return [dict(period_id=d,observation_endpoint=d,output_ids=[f'SHARADAR:{pid}'],
                 signal_at=(datetime.fromisoformat(cal[d]['ready_at'])+timedelta(seconds=plus)).isoformat())
            for d in days]


def run(api,p,qs,sources=None,*,stc=h.STC_PROFILE,mode=h.MONTH):
    scope=api.bind(p,qs,sources=sources,stc_profile=stc,schedule_profile=mode)
    return api.calculate(p,scope)


def key(r):
    return (r['source_id'],r['period_id'],r['security_id'],r['component_id'])


def stable(rows):
    return {key(r):{k:v for k,v in r.items() if k not in {'scope_input_fingerprint','input_hash'}} for r in rows}


def ema(x,n):
    coeff=F(2,n+1)
    start=sum(x[:n])/n
    # Closed form, independently evaluated after the seed mean.
    suffix=x[n:]
    return (1-coeff)**len(suffix)*start+sum(
        (1-coeff)**i*coeff*v for i,v in enumerate(reversed(suffix)))


def rsi(x):
    d=[b-a for a,b in zip(x,x[1:])]
    pos=sum(max(a,0) for a in d[:14])/14
    neg=sum(max(-a,0) for a in d[:14])/14
    for delta in d[14:]:
        pos=(13*pos+max(0,delta))/14
        neg=(13*neg+max(0,-delta))/14
    return 100*pos/(pos+neg) if pos+neg else F(50)


def stc_exact(x):
    # Independent two-stage literal Fraction oracle. EMA histories align at the
    # first slow observation. The copied input is not an output of any kernel.
    spreads=[ema(x[27:50],23)-ema(x[:50],50)]
    fast=sum(x[27:50])/23
    slow=sum(x[:50])/50
    assert spreads[0]==fast-slow
    for v in x[50:]:
        fast=(v+11*fast)/12
        slow=(2*v+49*slow)/51
        spreads.append(fast-slow)

    def transform(data):
        smooth=[]
        fraction=F(0)
        for start in range(len(data)-9):
            block=data[start:start+10]
            low,high=min(block),max(block)
            fraction=100*(block[-1]-low)/(high-low) if high!=low else fraction
            smooth.append((smooth[-1]+fraction)/2 if smooth else fraction)
        return smooth
    return transform(transform(spreads))[-1]


def literal_for_main(rows, parts):
    for row in rows:
        sid,day,native,_=key(row)
        if sid not in CORE:
            continue
        seq=[F(q['values']['close']) for d,q in sorted(parts[int(native.split(':')[1])][1].items()) if d.isoformat()<=day]
        assert row['status']=='FINITE', (sid,key(row),row['reason_codes'])
        pref='literal_'+sid+'_'+day+'_'+native
        if sid=='TALIB::EMA':
            expected=ema(seq,30)
        elif sid=='TALIB::RSI':
            expected=rsi(seq)
        else:
            expected=stc_exact(seq)
            cert=row['certificate']
            enc=cert['enclosure']
            lo,hi=(F(int(enc[k]),1<<256) for k in ('lo','hi'))
            exported=F.from_float(row['raw'])
            def within(value):
                return abs(exported-value)<=F(1,10**12)+F(1,10**10)*abs(value)
            assert_check(pref, lo<=expected<=hi and within(lo) and within(hi) and enc['scale_power2']==256
                         and cert['certificate_status']=='CERTIFIED_RATIONAL_TARGET'
                         and all(cert['export_certificate']['endpoint_checks']),
                         dict(expected=float(expected),raw=row['raw'],width=str(hi-lo)))
            continue
        assert_check(pref, math.isclose(float(expected), row['raw'],abs_tol=3e-11,rel_tol=1e-12),
                     dict(expected=float(expected),raw=row['raw']))


def verify_main(api):
    expected_raw=(HERE/'predeclared_keys.json').read_bytes()
    assert sha256(expected_raw).hexdigest()=='9142e7e496f9860699a4732540c0d8a0c024d519a03eb8153383bd902d314b35'
    parts={pid:fixture(api,pid) for pid in IDS}
    supplied={pid:prepare(api,pid,p) for pid,p in parts.items()}
    out=[]
    for i,pid in enumerate(IDS):
        rows=run(api,supplied[pid],schedules(pid,parts[pid],ANCHORS))
        out.extend(rows)
        # Reverse the evaluation order in an extended calendar, reusing the
        # same API runtime. No continuation import is exercised.
        added=fixture(api,pid,end='2010-06-11')
        appended=run(api,prepare(api,pid,added),schedules(pid,added,ANCHORS[::-1]))
        assert_check(f'append_and_order_same_seed_full_{pid}',stable(rows)==stable(appended),
                     {'rows':len(rows),'full_prefix_recompute':True})
        # Early endpoint through stopped prefix, then same-prefix replay.
        early=fixture(api,pid,end=ANCHORS[0])
        one=run(api,prepare(api,pid,early),schedules(pid,early,(ANCHORS[0],)))
        assert_check(f'truncated_then_extended_{pid}',stable(one)==stable(
            [r for r in rows if r['period_id']==ANCHORS[0]]),{'rows':len(one)})

    keys=[key(r) for r in out]
    assert_check('complete_predeclared_1264',len(keys)==1264 and len(set(keys))==1264
                 and sorted(map(list,keys))==json.loads(expected_raw)['keys'])
    assert_check('all_source_binding_kind_roles_and_clock',all(
        r['project_version']==api.engine.catalog[r['source_id']]['effective_project_version']
        and r['source_version']==api.engine.catalog[r['source_id']]['source_version']
        and r['parameters']==api.engine.catalog[r['source_id']]['parameters']
        and r['route_id']==api.engine.routes[r['source_id']]['route_id']
        and r['origin']==api.base.FIXTURE and r['production_profile']==h.PROFILE
        and r['actual_published_at'] is None and r['actual_available_at'] is None and r['score'] is None
        and r['observation_endpoint']==r['period_id'] and r['input_frequency']=='daily'
        and r['output_schedule_profile']==h.MONTH and r['seed_boundary_is_ipo'] is False
        and datetime.fromisoformat(r['signal_available_at'])-datetime.fromisoformat(r['quote_endpoint_assumed_available_at'])==timedelta(seconds=1)
        and r['earlier_history_scope']=='PRE_SNAPSHOT_HISTORY_NOT_VERIFIED'
        and ((r['status']=='FINITE' and type(r['raw'])==(int if r['scalar_kind']=='integer' else float)
              and math.isfinite(r['raw'])) or (r['status'] in {'SOURCE_NULL','HELD'} and r['raw'] is None))
        and (r['latest_input_available_at'] is None or datetime.fromisoformat(r['latest_input_available_at'])
             <=datetime.fromisoformat(r['signal_available_at']))
        for r in out))
    assert_check('all_recursive_seeds_follow_native_first_observation',all(
        r['seed_identity']['seed_date']==parts[int(r['security_id'].split(':')[1])][4].first_observed_date
        and r['seed_identity']['policy']=='DECLARED_CONTEXT_SEED_NO_RESET'
        and r['minimum_prefix_bars']==api.engine.rec['records'][r['source_id']]['minimum_prefix_bars']
        and r['seed_identity']['profile']==(h.STC_PROFILE if r['source_id']==h.STC else h.PROFILE)
        for r in out if r['source_id'] in api.engine.seeds))
    assert_check('hilbert_and_mama_use_frozen_state_and_certificate',
        all(r['status']=='FINITE' and r.get('certificate',{}).get('status') in {'CERTIFIED','CERTIFIED_INTEGER'}
            for r in out if r['source_id'] in HILBERT))
    clock_index={}
    for pid,p in supplied.items():
        for row in p.prepared.context.rows.values():
            for cell in row['fields'].values():
                clock_index[int(row['security_id'].split(':')[1]),cell['locator']]=cell['available_at']
    checked=0
    for r in out:
        if not r['dependency_locators']:
            continue
        pid=int(r['security_id'].split(':')[1])
        bound=[clock_index[pid,loc] for loc in r['dependency_locators']]
        if all(bound) and r['status']!='HELD':
            expected=max(map(datetime.fromisoformat,bound))
            assert expected==datetime.fromisoformat(r['latest_input_available_at']), key(r)
            checked+=1
    assert_check('visible_leaf_max_clock',checked>1100,{'evaluated_rows':checked})
    literal_for_main(out,parts)
    return parts,supplied,out


def verify_edges(api, parts, supplied):
    pid=IDS[0]
    base=parts[pid]
    late=ANCHORS[-1]
    q=schedules(pid,base,(late,))
    ema_sid='TALIB::EMA'
    asi='TALIB::ASI'
    rsi_sid='TALIB::RSI'
    subset=(ema_sid,asi,rsi_sid)
    endpoint_index=next(i for i,c in enumerate(base[0]) if c['date']==late)
    for name,fixture_args,source,st,reason in [
        ('earlier_unknown',{'unknown':True},ema_sid,'HELD','UNKNOWN_EARLIER_NATIVE_PREFIX'),
        ('first_bar_role_null',{'issue':('null',0)},ema_sid,'SOURCE_NULL','KNOWN_MISSING_REQUIRED_PREFIX_NO_RESET'),
        ('first_bar_open_unknown',{'issue':('open_unknown',0)},asi,'HELD','UNKNOWN_QUALITY:open'),
        ('interior_gap',{'issue':('absent',45)},ema_sid,'SOURCE_NULL','KNOWN_MISSING_REQUIRED_PREFIX_NO_RESET'),
        ('first_quality_bad',{'issue':('bad',0)},ema_sid,'SOURCE_NULL','KNOWN_MISSING_REQUIRED_PREFIX_NO_RESET'),
        ('first_clock_unknown',{'issue':('no_clock',0)},ema_sid,'HELD','UNKNOWN_CLOCK:close'),
        ('same_ready_clock_not_yet_visible',{'issue':('late',endpoint_index)},ema_sid,'HELD','DEPENDENCY_CLOCK_REJECT:close'),
        ('exact_score_equality_is_usable',{'issue':('at_score',endpoint_index)},ema_sid,'FINITE',None),
    ]:
        p=prepare(api,pid,fixture(api,pid,**fixture_args))
        row,=run(api,p,q,(source,))
        assert_check(name, row['status']==st and (reason is None or any(reason in x for x in row['reason_codes'])),
                     {k:row.get(k) for k in ('status','reason_codes','seed_identity','latest_input_available_at')})
        if row['seed_identity']:
            assert row['seed_identity']['seed_date']==p.history.first_observed_date
    late_new=fixture(api,pid,leading=endpoint_index-5)
    row,=run(api,prepare(api,pid,late_new),q,(ema_sid,))
    assert_check('late_new_native_warmup',row['status']=='SOURCE_NULL' and row['prefix_bars']==6
                 and row['reason_codes']==['INSUFFICIENT_DECLARED_SEED_WARMUP'])
    before,=run(api,prepare(api,pid,late_new),schedules(pid,late_new,(ANCHORS[0],)),(ema_sid,))
    assert_check('future_first_observation_no_seed_leak',before['status']=='SOURCE_NULL'
                 and before['seed_identity'] is None and before['dependency_locators']==[])
    known_no_native=fixture(api,pid,leading=len(base[0]))
    null,=run(api,prepare(api,pid,known_no_native),q,(ema_sid,))
    assert_check('covered_no_native_left_preserves_empty_key', null['status']=='SOURCE_NULL'
                 and null['reason_codes']==['NO_NATIVE_OBSERVATION_BY_ENDPOINT'])
    # Exact boundary at warmup for independently selected EMA and RSI.
    p=prepare(api,pid,base)
    for source,n,oracle in [(ema_sid,30,lambda seq:sum(seq)/30),(rsi_sid,15,rsi)]:
        days=tuple(base[0][i]['date'] for i in (n-2,n-1))
        a,b=run(api,p,schedules(pid,base,days),(source,),mode=h.EVENT)
        seq=[F(x['values']['close']) for x in list(base[1].values())[:n]]
        assert_check('warmup_exact_first_output_'+source,a['status']=='SOURCE_NULL' and b['status']=='FINITE'
                     and a['prefix_bars']==n-1 and b['prefix_bars']==n
                     and math.isclose(float(oracle(seq)), b['raw'],abs_tol=3e-11))
    flat,=run(api,prepare(api,pid,fixture(api,pid,kind='flat')),q,(rsi_sid,))
    assert_check('rsi_flat50_kept',flat['status']=='FINITE' and flat['raw']==50.0)
    fixed=api.calculate_fixed(supplied[pid],q,subset+(h.STC,))
    assert_check('fixed_validation_old_scope_callable',sum(r['reason_codes']==['BEFORE_REGISTERED_SEED'] for r in fixed)==3
                 and next(r for r in fixed if r['source_id']==h.STC)['reason_codes']==['DECLARED_SEED_NOT_IN_SUPPLIED_PREFIX'])
    not_selected,=run(api,supplied[pid],q,(h.STC,),stc=None)
    assert_check('named_stc_candidate_is_explicit',not_selected['status']=='HELD' and
                 not_selected['reason_codes']==['STC_NATIVE_START_PROFILE_NOT_SELECTED'])
    reject('stc_unknown_profile_refused','EXACT_STC_CANDIDATE_PROFILE',
           lambda:api.bind(supplied[pid],q,stc_profile='unregistered'))
    reject('month_ready_at_is_distinct_from_qualification_score','EXACT_PLUS_ONE_SECOND',
           lambda:api.bind(supplied[pid],schedules(pid,base,(late,),plus=0)))
    wrong_day=base[0][55]['date']
    reject('month_schedule_uses_terminal_session','MONTH_SAMPLE_REQUIRES_TERMINAL_SESSION',
           lambda:api.bind(supplied[pid],schedules(pid,base,(wrong_day,))))
    cal,obs,ops,prov,history=base
    reject('missing_leading_slice_rejected','COMPLETE_DECLARED_SNAPSHOT_LEFT_EDGE',
           lambda:api.prepare(pid,cal[1:],obs,ops,provenance=prov,history=history))
    reject('declared_seed_not_allowed_to_skip_observation','OBSERVED_FIRST_SESSION_MUST_MATCH_EVIDENCE',
           lambda:api.prepare(pid,cal,obs,ops,provenance=prov,
                              history=replace(history,first_observed_date=cal[1]['date'])))
    reject('other_native_history_rejected','SAME_NATIVE_HISTORY',
           lambda:api.prepare(pid,cal,obs,ops,provenance=prov,history=replace(history,native_id=IDS[1])))
    reject('reject_real_origin','EXACT_NATIVE_SUPPLY_PROVENANCE',
           lambda:api.prepare(pid,cal,obs,ops,provenance=dict(prov,origin='REAL'),history=history))
    original=api.bind(p,q,sources=(ema_sid,))
    invalid=dict(original,candidate='wrong')
    reject('false_profile_rejected','CANDIDATE_SCHEDULE_OR_SOURCE_SCOPE_DRIFT',
           lambda:api.calculate(p,invalid))
    p.prepared.context.rows[f'SHARADAR:{pid}',0]['fields']['close']['value']+=1.0
    reject('prepared_role_value_mutation_rejected','CANDIDATE_PREPARED_BINDING',
           lambda:api.calculate(p,original))


def verify_confirmation(api):
    pid=IDS[0]
    setup,confirm='2010-05-19','2010-05-20'
    parts=fixture(api,pid,pattern_days=(setup,confirm))
    q=schedules(pid,parts,(setup,confirm))
    rows=run(api,prepare(api,pid,parts),q,CANDLE,mode=h.EVENT)
    out={(r['source_id'],r['period_id']):r for r in rows}
    for sid in CANDLE:
        a,b=out[sid,setup],out[sid,confirm]
        assert_check('confirmed_candle_known_only_on_confirmation_'+sid,
            a['raw']==100 and b['raw']==200 and all(r['scalar_kind']=='integer' for r in [a,b])
            and len(b['dependency_locators'])>0
            and datetime.fromisoformat(b['latest_input_available_at'])==datetime.fromisoformat(parts[0][
                next(i for i,c in enumerate(parts[0]) if c['date']==confirm)]['ready_at']),
            {'setup':a['raw'],'confirmed':b['raw'],'latest':b['latest_input_available_at']})
    ix=next(i for i,c in enumerate(parts[0]) if c['date']==confirm)
    delayed=fixture(api,pid,pattern_days=(setup,confirm),issue=('late',ix))
    out2={(r['source_id'],r['period_id']):r for r in run(api,prepare(api,pid,delayed),q,CANDLE,mode=h.EVENT)}
    assert_check('late_confirmation_is_held_with_setup_preserved',all(
        out2[sid,setup]['raw']==100 and out2[sid,confirm]['raw'] is None and out2[sid,confirm]['status']=='HELD' for sid in CANDLE))
    candle=fixture(api,pid,pattern_days=(setup,confirm),kind='affine')
    shapes=run(api,prepare(api,pid,candle),q,('TALIB::FRACTAL','TALIB::ICHIMOKU'),mode=h.EVENT)
    assert_check('fractal_confirmation_and_ichimoku_raw_coordinate',len(shapes)==12 and all(
        r['observation_endpoint']==r['period_id'] and r['status']=='FINITE' for r in shapes))
    fractal=[r for r in shapes if r['source_id']=='TALIB::FRACTAL']
    assert_check('fractal_consumes_no_right_bars_after_calculation_day',all(
        int(loc.split(':')[-2]) <= 1_000_000+next(i for i,c in enumerate(candle[0]) if c['date']==r['period_id'])
        for r in fractal for loc in r['dependency_locators']))


def main():
    attempt = os.environ.get('B64_ATTEMPT','attempt1')
    assert attempt.isascii() and attempt.isalnum()
    print(f'B64 native PID={os.getpid()} {attempt}',flush=True)
    sys.addaudithook(observer)
    result={}
    try:
        api=h.Candidate(on_public_pins=PINS.update)
        parts,supplied,rows=verify_main(api)
        verify_edges(api,parts,supplied)
        verify_confirmation(api)
        result.update(keys=len(rows),sources=len({r['source_id'] for r in rows}),states=dict(Counter(r['status'] for r in rows)))
        coverage={sid:dict(state_counts={},components=api.engine.catalog[sid]['components'],
                        family=api.engine.plan['records'][sid]['group'],
                        fixed_seed=api.engine.seeds.get(sid),
                        changed_seed_boundary=sid in api.engine.seeds,
                        named_stc_profile=h.STC_PROFILE if sid==h.STC else None) for sid in api.engine.sources}
        for row in rows:
            count=coverage[row['source_id']]['state_counts']
            count[row['status']]=count.get(row['status'],0)+1
        with (HERE/f'{attempt}_coverage.json').open('x') as f:
            json.dump(coverage,f,ensure_ascii=False,sort_keys=True,indent=2)
            f.write('\n')
        result['status']='ARTIFICIAL_CANDIDATE_PASS'
        print(result,flush=True)
    except BaseException:
        result['status']='FAIL'
        result['error']=traceback.format_exc()
        raise
    finally:
        result.update(pid=os.getpid(),runtime_seconds=time.monotonic()-START,
                    rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024),
                    project_read_logical_bytes=USED,project_read_events=OPENS,checks=CHECKS,
                    real_payload_reads=0,old_answer_payload_reads=0,effect_calls=0)
        with (HERE/f'{attempt}_result.json').open('x') as f:
            json.dump(result,f,ensure_ascii=False,indent=2)
            f.write('\n')


if __name__=='__main__':
    main()
