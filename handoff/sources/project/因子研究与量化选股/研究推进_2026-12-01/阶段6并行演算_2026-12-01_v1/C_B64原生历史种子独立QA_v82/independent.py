"""Independent B64 tests. All price rows are generated below."""
from collections import Counter
from copy import deepcopy
from dataclasses import replace
from datetime import date, datetime, timedelta
from fractions import Fraction as F
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
from zoneinfo import ZoneInfo
import json
import math
import os
import resource
import sys
import time
import traceback

H = Path(__file__).resolve().parent
N = H.parent
P = N.parents[2]
B = N/'B_PRICE265原生历史种子候选_v64'
MANIFEST = '740eeac9daa046c33748d160271dc122e54154c190b170611256a2a3275c939d'
DAYS = ('2010-03-31','2010-08-31')
IDS = (982451,982452)
EMA, RSI, STC = ('TALIB::EMA','TALIB::RSI','TALIB::STC')
CANDLES = ('TALIB::CDLHIKKAKE','TALIB::CDLHIKKAKEMOD')
RUNTIME = {'checks':{},'audit_reads':[],'denied':[],'pin_readback':{}}
BUDGET = 64 * 2**20
for name in ('OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','VECLIB_MAXIMUM_THREADS','POLARS_MAX_THREADS','MKL_NUM_THREADS','NUMEXPR_NUM_THREADS'):
    os.environ[name]='2'


def tick(name, ok, evidence=None):
    if name in RUNTIME['checks']:
        raise ValueError(name)
    RUNTIME['checks'][name] = dict(ok=bool(ok),evidence=evidence)


def rejection(name, f, message):
    try:
        f()
    except ValueError as e:
        tick(name, message in str(e),str(e))
    else:
        tick(name,False,'unexpectedly accepted')


def binding(path, raw):
    result = dict(bytes=len(raw),sha256=sha256(raw).hexdigest())
    RUNTIME['pin_readback'][str(path)] = result
    return result


def bootstrap():
    raw = (B/'delivery_manifest.json').read_bytes()
    assert binding(B/'delivery_manifest.json', raw)['sha256'] == MANIFEST
    manifest = json.loads(raw)
    member_bytes = {}
    for rec in manifest['files']:
        path = B/rec['relative_path']
        assert path.parent == B
        body = path.read_bytes()
        assert binding(path,body) == {k:rec[k] for k in ('bytes','sha256')}
        member_bytes[path.name] = body
    assert len(member_bytes)==15
    original = json.loads(member_bytes['attempt3_result.json'])
    tick('producer_claim_bound_to_manifest',manifest['source_count']==265 and manifest['component_count']==316
         and original['keys']==1264 and len(original['checks'])==51
         and all(v['ok'] for v in original['checks'].values()))
    RUNTIME['author_original'] = dict(keys=original['keys'], checks=len(original['checks']), states=original['states'],
        prior_attempts=json.loads(member_bytes['execution_receipt.json'])['prior_attempts'])
    allowed = {Path(v['path']).resolve() for v in original['project_read_events']}
    allowed.add(B/'native_history.py')
    a62 = N/'A_PRICE265跨日期人工供给_v62'
    allowed.add(a62/'delivery_manifest.json')
    usage=sum(v['bytes'] for v in RUNTIME['pin_readback'].values())
    def audit(event, args):
        nonlocal usage
        if event not in ('open','ctypes.dlopen') or not isinstance(args[0],(str,bytes,os.PathLike)):
            return
        path = Path(os.fsdecode(args[0])).resolve()
        if not path.is_relative_to(P) or '.venv-qlib' in path.parts or '.venv' in path.parts or path.is_relative_to(H):
            return
        bad=('dependency_windows','artificial_outputs','typed_beta','incident','label','factor_rows','raw_outputs','raw_results')
        if path not in allowed or path.suffix not in {'.py','.json','.dylib','.c','.md','.so','.csv','.txt'} or any(
                word in path.name.lower() for word in bad):
            RUNTIME['denied'].append(str(path))
            raise RuntimeError(f'UNLISTED_PUBLIC_READ {path}')
        size=path.stat().st_size
        if usage+size>BUDGET:
            raise RuntimeError(f'LOGICAL_CONTROL_READ_LIMIT {usage+size}')
        usage+=size
        RUNTIME['audit_reads'].append(dict(path=str(path),logical_bytes=size,event=event))
    sys.addaudithook(audit)
    name='_c82_b64_native_history'
    module=module_from_spec(spec_from_file_location(name,B/'native_history.py'))
    sys.modules[name]=module
    exec(compile(member_bytes['native_history.py'],str(B/'native_history.py'),'exec'),vars(module))
    return module, module.Candidate(on_public_pins=allowed.update)


def price(i, pid):
    # Positive binary-exact artificial prices with both rises and falls.
    return F(1360 + 2*i + ((i*i*3 + 11*i + pid%13) % 37), 16)


def fixture(h, api, pid, *, through=DAYS[-1], leading=0, gap=None, late=None, candles=None):
    begin=date(2009, 11, 2)
    end=date.fromisoformat(through)
    dates=[]
    day=begin
    while day<=end or dates[-1]<=end:
        if day.weekday()<5:
            dates.append(day)
        day+=timedelta(days=1)
    def close_time(d):
        return datetime(d.year,d.month,d.day,16,tzinfo=ZoneInfo('America/New_York')).isoformat()
    calendar=[dict(date=d.isoformat(),close_at=close_time(d),ready_at=close_time(n)) for d,n in zip(dates,dates[1:])]
    observed,opens={},{}
    for i,d in enumerate(dates[:-1]):
        if i<leading or i==gap:
            continue
        c=float(price(i,pid))
        if d.isoformat()>DAYS[-1]:
            c*=17
        op=c-0.5
        hi,lo=c+1.25,c-1.25
        if candles and i in candles:
            hi,lo,c=map(float,candles[i])
            op=(hi+lo)/2.0
        ordinal=pid*1000+i
        opens[pid,d,ordinal]=op
        values=dict(high=hi,low=lo,close=c,closeadj=c*1.5,closeunadj=c*2,volume=float(600+(17*i%59)))
        at=datetime.fromisoformat(calendar[i]['ready_at'])
        if i==late:
            at+=timedelta(seconds=3)
        observed[d]=dict(security_id=f'SHARADAR:{pid}',date=d.isoformat(),origin=api.base.FIXTURE,present=True,
            actual_published_at=None,actual_available_at=None,locator=f'SYNTHETIC_A61:P:4:{i}:{ordinal}',
            assumed_available_at=at.isoformat(),values=values,quality=dict.fromkeys(values,True),
            observed_null=[],field_issue_mask=0)
    prov=dict(origin=api.base.FIXTURE,snapshot='B54_FIXTURE_C82_SNAPSHOT',calendar_id='B54_FIXTURE_C82_WEEKDAYS',
              open_projection_sha='a'*64,base_supply_sha='b'*64)
    history=h.HistoryBoundary(pid,calendar[0]['date'],min(observed).isoformat() if observed else None,h.BOUND,
                              f'ARTIFICIAL:C82_FULL_GRID:{pid}')
    return calendar,observed,opens,prov,history


def prepare(api, pid, packet):
    cal,obs,opens,prov,hist=packet
    return api.prepare(pid,cal,obs,opens,provenance=prov,history=hist)


def schedules(pid, packet, days):
    cal={c['date']:c for c in packet[0]}
    return [dict(period_id=d,observation_endpoint=d,output_ids=[f'SHARADAR:{pid}'],
                 signal_at=(datetime.fromisoformat(cal[d]['ready_at'])+timedelta(seconds=1)).isoformat()) for d in days]


def run(h, api, p, calls, sources=None, month=False, stc=True):
    scope=api.bind(p,calls,sources=sources,schedule_profile=h.MONTH if month else h.EVENT,
                   stc_profile=h.STC_PROFILE if stc else None)
    return api.calculate(p,scope)


def key(r):
    return (r['source_id'],r['period_id'],r['security_id'],r['component_id'])


def stable(rows):
    return {key(r):{k:v for k,v in r.items() if k not in ('scope_input_fingerprint','input_hash')} for r in rows}


def weighted(init, tail, alpha):
    # Explicit geometric weights. No recursive implementation is used as the oracle.
    decay=1-alpha
    n=len(tail)
    return init * decay**n + alpha*sum(x*decay**(n-1-i) for i,x in enumerate(tail))


def ema(x, width=30):
    return weighted(sum(x[:width])/width,x[width:],F(2,width+1))


def rsi(x):
    pairs=[v-u for u,v in zip(x,x[1:])]
    up=[max(d,0) for d in pairs]
    dn=[max(-d,0) for d in pairs]
    pos=weighted(sum(up[:14],F(0))/14,up[14:],F(1,14))
    neg=weighted(sum(dn[:14],F(0))/14,dn[14:],F(1,14))
    return 100*pos/(pos+neg) if pos+neg else F(50)


def stc(x):
    macd=[ema(x[27:j],23)-ema(x[:j],50) for j in range(50,len(x)+1)]
    def smooth(seq):
        last=F(0)
        raw=[]
        for j in range(10,len(seq)+1):
            a=seq[j-10:j]
            lo,hi=min(a),max(a)
            if hi>lo:
                last=100*(a[-1]-lo)/(hi-lo)
            raw.append(last)
        return [weighted(raw[0],raw[1:j],F(1,2)) for j in range(1,len(raw)+1)]
    return smooth(smooth(macd))[-1]


def close_series(packet, day):
    return [F.from_float(x['values']['close']) for d,x in sorted(packet[1].items()) if d.isoformat()<=day]


def clock_text(text):
    return datetime.fromisoformat(text)


def volume_model(rows, packet, hist):
    cal={r['date']:r for r in packet[0]}
    observed={':'.join(x['locator'].split(':')[-3:]):
              x for x in packet[1].values()}
    count=0
    maxbad=[]
    for r in rows:
        d=r['period_id']
        stamp=clock_text(r['signal_available_at'])
        prefix=r.get('seed_identity')
        facts=r['dependency_locators']
        if not (r['actual_published_at'] is r['actual_available_at'] is r['score'] is None
                and r['seed_boundary_is_ipo'] is False and r['origin']=='ARTIFICIAL_NATIVE_SHAPE'
                and r['quote_endpoint_assumed_available_at']==cal[d]['ready_at']
                and stamp==clock_text(cal[d]['ready_at'])+timedelta(seconds=1)):
            maxbad.append((key(r),'public_clocks_or_identity'))
        if prefix and prefix['seed_date']!=hist.first_observed_date:
            maxbad.append((key(r),'prefix_start'))
        clocks=[]
        for loc in facts:
            if ':P:' in loc:
                coord=loc.split(':P:',1)[1].rsplit(':',1)[0]
                x=observed.get(coord)
                if not x or x['date']>d:
                    maxbad.append((key(r),'future_or_missing_leaf',loc))
                else:
                    clocks.append(clock_text(x['assumed_available_at']))
        if clocks and len(clocks)==len(facts):
            count+=1
            if max(clocks)!=clock_text(r['latest_input_available_at']):
                maxbad.append((key(r),'independent_locator_max_clock'))
    return count,maxbad


def main(h,api):
    outputs=[]
    prepared={}
    exact_count=0
    for j,pid in enumerate(IDS):
        first=7 if j==0 else 16
        packet=fixture(h,api,pid,leading=first)
        p=prepare(api,pid,packet)
        rows=run(h,api,p,schedules(pid,packet,DAYS),month=True)
        outputs.extend(rows)
        prepared[pid]=(p,packet,rows)
        count,bad=volume_model(rows,packet,packet[4])
        exact_count+=count
        tick(f'actual_public_clock_and_leaf_max_{pid}',not bad and count>500,dict(count=count,issues=bad[:4]))
        source_rows=[r for r in rows if r['source_id'] in (EMA,RSI,STC)]
        for r in source_rows:
            sid,day,_,_=key(r)
            prefix=close_series(packet,day)
            expected={EMA:ema,RSI:rsi,STC:stc}[sid](prefix)
            name=f'{sid}/{pid}/{day}'
            if sid==STC:
                proof=r['certificate']
                box=proof['enclosure']
                lo,hi=[F(int(box[k]),2**256) for k in ('lo','hi')]
                raw=F.from_float(r['raw'])
                limit=lambda bound:F(1,10**12)+F(1,10**10)*abs(bound)
                tick(name,r['status']=='FINITE' and r['recursive_profile']==h.STC_PROFILE and box['scale_power2']==256
                     and proof['certificate_status']=='CERTIFIED_RATIONAL_TARGET' and lo<=expected<=hi
                     and all(abs(raw-b)<=limit(b) for b in (lo,hi)) and proof['history_outputs']==len(prefix)-67,
                     dict(expected=float(expected),raw=r['raw'],width_num=(hi-lo).numerator,width_denom_log2=(hi-lo).denominator.bit_length()-1))
            else:
                tick(name,r['status']=='FINITE' and math.isclose(r['raw'],float(expected),abs_tol=3e-11,rel_tol=1e-12)
                     and r['prefix_bars']==len(prefix),dict(expected=float(expected),raw=r['raw'],prefix=len(prefix)))
        extra=fixture(h,api,pid,through='2010-09-10',leading=first)
        replay=run(h,api,prepare(api,pid,extra),schedules(pid,extra,DAYS[::-1]),month=True)
        tick(f'all_632_future_append_reverse_invariant_{pid}',stable(rows)==stable(replay))
        short=fixture(h,api,pid,through=DAYS[0],leading=first)
        early=run(h,api,prepare(api,pid,short),schedules(pid,short,DAYS[:1]),month=True)
        tick(f'full_prefix_recompute_and_truncate_{pid}',stable(early)==stable(r for r in rows if r['period_id']==DAYS[0]))
    expected={(sid,d,f'SHARADAR:{pid}',c) for sid,r in api.engine.catalog.items() for c in r['components'] for d in DAYS for pid in IDS}
    tick('actual_complete_1264_new_keys',len(outputs)==len(expected)==1264 and {key(r) for r in outputs}==expected)
    route_bad=[]
    rec_count=0
    for row in outputs:
        sid=row['source_id']
        contract=api.engine.catalog[sid]
        if (row['source_version'] != contract['source_version']
                or row['project_version'] != contract['effective_project_version']
                or row['parameters'] != contract['parameters']
                or row['route_id'] != api.engine.routes[sid]['route_id']):
            route_bad.append(key(row))
        if sid in api.engine.seeds:
            rec_count+=1
            p0=prepared[int(row['security_id'].split(':')[1])][0]
            expected_profile=h.STC_PROFILE if sid==STC else h.PROFILE
            seed_info=row.get('seed_identity') or {}
            if (seed_info.get('seed_date') != p0.history.first_observed_date
                    or seed_info.get('seed_index') != p0.first_index
                    or row['recursive_profile'] != expected_profile):
                route_bad.append(key(row))
    tick('source_project_parameter_route_and_recursive_identity_all_keys',
         not route_bad and rec_count>77,dict(recursive_rows=rec_count,differences=route_bad[:5]))
    type_bad=[key(r) for r in outputs if not (r['status']=='FINITE' and type(r['raw']) is (int if r['scalar_kind']=='integer' else float)
                                             or r['status'] in ('HELD','SOURCE_NULL') and r['raw'] is None)]
    tick('all_rows_declared_scalar_kinds_preserved',not type_bad,type_bad[:5])
    RUNTIME['independent_scope']=dict(keys=len(outputs),sources=len({r['source_id'] for r in outputs}),
        components=len({(r['source_id'],r['component_id']) for r in outputs}),exact_leaf_max_rows=exact_count,
        states=Counter(r['status'] for r in outputs),known_source_versions=len({(r['source_id'],json.dumps(r['source_version'],sort_keys=True)) for r in outputs}))
    pid=IDS[0]
    p,packet,rows=prepared[pid]
    cal=packet[0]
    seed=p.first_index
    def at_indexes(*ix):
        return schedules(pid,packet,tuple(cal[i]['date'] for i in ix))
    for sid,n,oracle in ((EMA,30,lambda x:sum(x)/30),(RSI,15,rsi),(STC,68,stc)):
        before,a=run(h,api,p,at_indexes(seed+n-2,seed+n-1),(sid,))
        first=close_series(packet,a['period_id'])
        tick(f'{sid}_first_initialized_prefix_boundary',
             before['status']=='SOURCE_NULL' and before['prefix_bars']==n-1 and a['status']=='FINITE'
             and a['prefix_bars']==n and math.isclose(a['raw'],float(oracle(first)),abs_tol=3e-11,rel_tol=1e-12))
    unseen,=run(h,api,p,at_indexes(seed-1),(EMA,))
    tick('before_first_observation_no_future_seed',unseen['status']=='SOURCE_NULL' and unseen['seed_identity'] is None
         and not unseen['dependency_locators'])
    cal0,obs,opens,prov,hist=packet
    rejection('first_observation_cannot_skip_bound_seed',
              lambda:api.prepare(pid,cal0,obs,opens,provenance=prov,history=replace(hist,first_observed_date=cal[seed+1]['date'])),
              'OBSERVED_FIRST_SESSION_MUST_MATCH_EVIDENCE')
    held=prepare(api,pid,(cal0,obs,opens,prov,replace(hist,status=h.UNKNOWN)))
    results=run(h,api,held,at_indexes(seed+100),(EMA,RSI,STC))
    tick('unknown_earlier_history_still_held',len(results)==3 and all(r['status']=='HELD' and r['reason_codes']==['UNKNOWN_EARLIER_NATIVE_PREFIX'] for r in results))
    interior=seed+34
    missing=fixture(h,api,pid,leading=seed,gap=interior)
    gap=run(h,api,prepare(api,pid,missing),at_indexes(interior+85),(EMA,RSI,STC))
    tick('missing_grid_slot_does_not_reseed_after_85_future_rows',len(gap)==3 and all(
        r['raw'] is None and r['status']=='SOURCE_NULL' and r['seed_identity']['seed_index']==seed
        and 'KNOWN_MISSING_REQUIRED_PREFIX_NO_RESET' in r['reason_codes'] for r in gap))
    nonstc,=run(h,api,p,at_indexes(seed+100),(STC,),stc=False)
    tick('STC_default_does_not_silently_select_new_profile',
         nonstc['status']=='HELD' and nonstc['reason_codes']==['STC_NATIVE_START_PROFILE_NOT_SELECTED'] and nonstc['certificate'] is None)
    rejection('wrong_explicit_STC_profile_rejected',lambda:api.bind(p,at_indexes(seed+100),stc_profile=h.PROFILE,
                 sources=(STC,),schedule_profile=h.EVENT),'EXACT_STC_CANDIDATE_PROFILE')

    formation=60
    bars=dict(zip(range(formation-3,formation+5),((130,95,110),(126,99,99),(121,104,111),(118,101,108),
                   (121,101,121),(122,101,119),(126,101,123),(127,101,124))))
    def test_candles(data,late=None):
        v=fixture(h,api,pid,leading=0,candles=data,late=late)
        dates=tuple(v[0][i]['date'] for i in range(formation,formation+5))
        xx=run(h,api,prepare(api,pid,v),schedules(pid,v,dates),CANDLES)
        return {sid:[next(r for r in xx if r['source_id']==sid and r['period_id']==d) for d in dates] for sid in CANDLES}
    through3=test_candles(bars)
    day4=dict(bars)
    day4[formation+3]=(126,101,120)
    through4=test_candles(day4)
    delayed=test_candles(bars,formation+3)
    for sid in CANDLES:
        a=[r['raw'] for r in through3[sid]]
        b=[r['raw'] for r in through4[sid]]
        d=[r['raw'] for r in delayed[sid]]
        tick(f'{sid}_strict_threshold_confirm_on_third_and_not_fourth',a==[100,0,0,200,0] and b==[100,0,0,0,0],dict(through3=a,through4=b))
        tick(f'{sid}_late_confirmation_holds_only_when_consumed',
             d[:4]==[100,0,0,None] and delayed[sid][3]['status']=='HELD'
             and all(r['scalar_kind']=='integer' for r in delayed[sid]),d)

    # A returned row is a public value. Changing it must not modify the next calculation's proof.
    request=at_indexes(seed+102)
    x,=run(h,api,p,request,(STC,))
    original=deepcopy(x['certificate'])
    x['certificate']['enclosure']['lo']=str(101*(1<<256))
    fresh,=run(h,api,p,request,(STC,))
    tick('STC_returned_proof_mutation_cannot_pollute_later_call',fresh['certificate']==original,
         dict(same_object=fresh['certificate'] is x['certificate'],
              mutated_value_returned=fresh['certificate']['enclosure']['lo']==x['certificate']['enclosure']['lo'],
              later_state=fresh['status'],later_raw=fresh['raw'],
              later_certificate_status=fresh['certificate']['certificate_status']))


if __name__=='__main__':
    start=time.monotonic()
    print(f'C82 START PID {os.getpid()}',flush=True)
    code=0
    attempt=sys.argv[1] if len(sys.argv)>1 else 'run1'
    try:
        h,api=bootstrap()
        main(h,api)
        code=2 if not all(v['ok'] for v in RUNTIME['checks'].values()) else 0
    except BaseException:
        code=1
        RUNTIME['exception']=traceback.format_exc()
        print(RUNTIME['exception'],flush=True)
    finally:
        rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)
        RUNTIME.update(pid=os.getpid(),native_exit=code,rss_bytes=rss,wall_seconds=time.monotonic()-start,threads=2,
            control_logical_bytes=sum(x['bytes'] for x in RUNTIME['pin_readback'].values())+
            sum(x['logical_bytes'] for x in RUNTIME['audit_reads']),
            real_inputs=0,old_value_inputs=0,forbidden_window_opens=0,labels_or_effects=0)
        with (H/f'{attempt}_result.json').open('x') as f:
            json.dump(RUNTIME,f,ensure_ascii=False,indent=2)
        print(f'C82 END PID {os.getpid()} exit {code} checks {len(RUNTIME["checks"])} RSS {rss}',flush=True)
    sys.exit(code)
