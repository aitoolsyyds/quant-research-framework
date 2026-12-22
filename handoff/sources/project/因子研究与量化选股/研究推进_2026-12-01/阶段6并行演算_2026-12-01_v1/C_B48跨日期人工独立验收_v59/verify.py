"""C59 independent public-synthetic calls at the frozen B48 API."""
from collections import Counter
from datetime import date, datetime, timedelta
from calendar import monthrange
from copy import deepcopy
from decimal import Decimal
from fractions import Fraction as F
from hashlib import sha256
from pathlib import Path
import json
import math
import os
import re
import resource
import sys
import time
import types

H = Path(__file__).resolve().parent
N = H.parent
P = N / 'B_月窗参考61跨日期适配_v48'
C = N / 'C_MONTH参考61跨日期独立验收准备_v58'
BOARD = N.parents[1]
RUNTIME = N.parent / '阶段5顺序数据验收/B_全局清洗底座/engine_comparison_v1/runtime'
IDS = ['ARTIFICIAL:C59_990001', 'ARTIFICIAL:C59_990002']
SCORES = {'201912': '2020-01-02T21:00:00+00:00', '202104': '2021-05-03T21:00:00+00:00'}
PERIODS = list(SCORES)
MAX_READ = 64 * 2**20
H52 = 'OSAP:2026.10:High52'
MOM = 'OSAP:2026.10:Mom12m'
JKP = 'JKP153:ret_3_1'
VOL = 'OSAP:2026.10:VolumeTrend'
LONG = 'OSAP:2026.10:MomSeason16YrPlus'
RMAX = ['JKP153:rmax1_21d', 'JKP153:rmax5_21d']
CHECKS, DETAILS = [], {}
READS = Counter()
ALLOWED = set()
PUBLIC_BYTES = 0


def audit(event, args):
    global PUBLIC_BYTES
    if event != 'open' or not isinstance(args[0], (str, bytes, os.PathLike)):
        return
    path = Path(os.fsdecode(args[0])).absolute()
    if not path.is_relative_to(BOARD) or path.is_relative_to(H):
        return
    if path not in ALLOWED and not path.is_relative_to(RUNTIME):
        raise RuntimeError('UNAPPROVED_BOARD_OPEN:' + str(path))
    if path.is_relative_to(RUNTIME) and not (path.suffix in ('.py', '.pyc', '.so') or path.name in ('METADATA', 'WHEEL', 'RECORD')):
        raise RuntimeError('NONCODE_RUNTIME_OPEN:' + str(path))
    count = path.stat().st_size if path.is_file() else 0
    if PUBLIC_BYTES + count > MAX_READ:
        raise RuntimeError('CONTROL_CAP')
    PUBLIC_BYTES += count
    READS[str(path)] += 1


def blob(path, pin=None):
    ALLOWED.add(path)
    raw = path.read_bytes()
    if pin and (len(raw) != pin['bytes'] or sha256(raw).hexdigest() != pin['sha256']):
        raise ValueError('PIN_DRIFT:' + str(path))
    return raw


def manifest(path, digest):
    raw = blob(path)
    if sha256(raw).hexdigest() != digest:
        raise ValueError('MANIFEST_DRIFT:' + str(path))
    return {Path(r.get('relative_path', r.get('path'))).name: r for r in json.loads(raw)['files']}


def execute(name, path, raw):
    module = types.ModuleType(name)
    module.__file__ = str(path)
    sys.modules[name] = module
    exec(compile(raw, str(path), 'exec'), vars(module))
    return module


def check(name, ok, evidence=None):
    CHECKS.append({'name': name, 'pass': bool(ok), **({'evidence': evidence} if evidence is not None else {})})


def rejected(name, fn, expected):
    try:
        fn()
    except (ValueError, TypeError) as exc:
        check(name, expected in str(exc), str(exc))
    else:
        check(name, False, 'accepted')


def stamp(day):
    return day + 'T21:00:00+00:00'


def mnum(m):
    return int(m[:4])*12 + int(m[-2:])-1


def mlabel(i):
    y, m = divmod(i, 12)
    return f'{y:04d}{m+1:02d}'


def key(r):
    return tuple(r[k] for k in ('source_id','period_id','security_id','component_id'))


def comparable(r):
    fields = ('raw_kind','state','latest_input_available_at','unit_basis','dependency_locators',
              'source_version','project_version','parameters','signal_available_at')
    raw = r['raw_value']
    return (None if raw is None else raw.hex(), *(r.get(f) for f in fields))


def make_packet(api, mod, cases, *, variant='main', future=False):
    start = date(2015,1,1)
    stop = date(2021,5,4 if future else 3)
    dates = [str(d) for i in range((stop-start).days+1)
             if (d := start+timedelta(days=i)).weekday()<5 and d != date(2020,1,1)]
    ends = {}
    for d in dates:
        ends[d[:7].replace('-','')] = d
    sessions = [{'date':d, 'close_at':stamp(d),
                 'input_ready_at':stamp(dates[i+1] if i+1<len(dates) else str(date.fromisoformat(d)+timedelta(days=1)))}
                for i,d in enumerate(dates)]
    months = {s['date'][:7].replace('-',''): s['input_ready_at'] for s in sessions
              if s['date']==ends[s['date'][:7].replace('-','')] and s is not sessions[-1]}
    data_ids = dict(zip(IDS, cases['ids']))
    months_input = {(x['id'],x['month']):x for x in cases['monthly']}
    h52 = {(x['id'],x['date']):x for x in cases['high52']}
    mask = {x['date']:x['market_nonmissing'] for x in cases['ff3_boolean_mask']}
    index = {(x['id'],x['date']):F(x['price_index_exact']) for x in cases['rf_price_index']}
    rf_pct = {p: Decimal(next(x['rf_percent'] for x in cases['expected'] if x.get('role') and x['period']==p)) for p in PERIODS}
    for old in cases['ids']:
        for p in PERIODS:
            ds = sorted(d for (s,d) in index if s==old and d[:7].replace('-','')==p)
            prev = max(d for (s,d) in index if s==old and d<ds[0] and ds[0][:7]!=d[:7])
            scale = F(months_input[old,prev[:7].replace('-','')]['price_index'])/index[old,prev]
            for d in ds+[prev]:
                index[old,d] *= scale
    rows = []
    for i,s in enumerate(sessions):
        d = s['date']
        m = d[:7].replace('-','')
        for pid,old in data_ids.items():
            rec = months_input.get((old,m),{'price_index':500,'observed_volume':6000,'volume_month_observed':True})
            split = 25.0 + (i%9)/16
            if (old,d) in h52 and h52[old,d]['split_close'] is not None:
                split = float(h52[old,d]['split_close'])
            quality = dict.fromkeys(mod.FIELDS,True)
            # Give the final row an independent price role. Test proved P NULL separately.
            if (old,d) in h52 and h52[old,d]['split_close'] is None:
                split = float(h52[old,dates[i-1]]['split_close']) - 1
            level = index.get((old,d), F(rec['price_index']) if d==ends[m] else F(rec['price_index'])+F(i%13,64))
            volume = float(rec['observed_volume'] or 0) if d==ends[m] else 0.0
            present = variant!='volume' or rec['volume_month_observed']
            values = dict(close=split, high=split+2,low=split-2, closeadj=float(level),
                          closeunadj=split*2,volume=volume) if present else dict.fromkeys(mod.FIELDS)
            issue = 0
            if variant=='high_null' and (old,d) in h52 and h52[old,d]['split_close'] is None:
                values['close'] = None
                issue = 8
            if variant=='unknown_price' and pid==IDS[1] and d==ends['202103']:
                values['closeadj'] = None
            if future and d=='2021-05-04':
                f = cases['mutations']['future_append']
                values.update(close=float(f['split_close']),high=float(f['split_close'])+2,
                              low=float(f['split_close'])-2,closeadj=float(f['price_index']),volume=float(f['volume']))
            rows.append(dict(origin='ARTIFICIAL', security_id=pid, date=d, present=present, values=values,
                             quality=quality,field_issue_mask=issue, locator=f'ARTIFICIAL:C59:{pid}:{d}',
                             assumed_available_at=s['input_ready_at'], actual_published_at=None,actual_available_at=None))
    ff = [dict(date=d,state='KNOWN',market_nonmissing=mask.get(d,True),
               assumed_available_at=months.get(d[:7].replace('-','')),locator='ARTIFICIAL:C59:MASK:'+d) for d in dates]
    rf = [dict(month=m,state='VALID',value=rf_pct.get(m,Decimal('0.21')),
               assumed_available_at=at,locator='ARTIFICIAL:C59:RF:'+m) for m,at in months.items()]
    rr = api.code.rf
    packet = dict(origin='ARTIFICIAL',snapshot='ARTIFICIAL_C59',calendar_id='ARTIFICIAL_C59_NOT_XNAS',
                  ids=IDS.copy(),sessions=sessions,rows=rows,units=dict(mod.FIELDS),
                  reference=dict(identity='ARTIFICIAL_C59_REFERENCE',vintage=mod.RF_VINTAGE,
                     ff3=dict(family='FF3',route_id=rr.MASK_ROUTE,value_kind='BOOL_DATE_VALIDITY_ONLY',rows=ff),
                     rf=dict(route_id=rr.RF_ROUTE,frequency='monthly',unit='PERCENT_PER_MONTH',rows=rf)))
    qs = [dict(period_id=p,observation_endpoint=ends[p],score_at=SCORES[p],output_ids=IDS.copy()) for p in PERIODS]
    return packet, qs


def run(api, prepared, schedules, sources=None):
    scope = api.bind(prepared,schedules,sources)
    rows = api.calculate(prepared,scope)
    result = {key(r):r for r in rows}
    if len(rows)!=len(result):
        raise ValueError('DUPLICATE_ROWS')
    return result


def rounded_ratio(n, d):
    return float(F(n) / F(d)) - 1.0


def numeric(name, row, ideal, candidates):
    actual = row['raw_value']
    meta = {'actual':actual,'ideal':str(ideal),'candidate_hex':[x.hex() for x in candidates]}
    if actual is not None:
        meta['absolute_error_to_ideal'] = str(abs(F(actual)-ideal))
        meta['actual_hex'] = actual.hex()
    check(name, row['state']=='FINITE' and actual in candidates, meta)


def long_packet(packet):
    p = deepcopy(packet)
    p['ids'] = [IDS[0]]
    p['sessions'] = []
    p['rows'] = []
    p['reference']['rf']['rows'] = []
    p['reference']['ff3']['rows'] = []
    dates = []
    for i in range(289):
        y,m = divmod(i,12)
        dates.append(str(date(1999+y,m+1,monthrange(1999+y,m+1)[1])))
    vals = [float(90+F(i,2)+F(i%11,16)) for i in range(289)]
    for i,d in enumerate(dates):
        at = stamp(dates[min(i+1,288)] if i<288 else '2023-02-28')
        p['sessions'].append(dict(date=d, close_at=stamp(d), input_ready_at=at))
        r = deepcopy(packet['rows'][0])
        r.update(date=d,assumed_available_at=at,locator='ARTIFICIAL:C59:LONG:'+d)
        r['values'].update(closeadj=vals[i])
        p['rows'].append(r)
    return p,vals,[dict(period_id='202212',observation_endpoint='2022-12-31',score_at=stamp('2023-01-31'),output_ids=[IDS[0]])]


def verify():
    sys.addaudithook(audit)
    pin_b = manifest(P/'delivery_manifest.json','9ce864369450a865c7227f2cbd26b75cff3627336c9382e404b2a48e599e8d4d')
    pin_c = manifest(C/'delivery_manifest.json','de04aae0209fbd1e1532c188bb7121b9a487c7686867107a9bdedc79e36c0341')
    pb = blob(P/'public_pins.json',pin_b['public_pins.json'])
    pin_payload = json.loads(pb)
    ALLOWED.update(Path(x['path']) for x in pin_payload.values())
    component = P/'component_reuse.py'
    scoped = P/'scoped.py'
    execute('component_reuse', component, blob(component,pin_b[component.name]))
    mod = execute('scoped',scoped,blob(scoped,pin_b[scoped.name]))
    for item in pin_c.values():
        path = C/Path(item['path']).name
        if path.name not in {'artificial_cases.json','scope.json'}:
            blob(path,item)
    cases = json.loads(blob(C/'artificial_cases.json',pin_c['artificial_cases.json']))
    contract = json.loads(blob(C/'scope.json',pin_c['scope.json']))
    api = mod.API()
    check('19_dependency_payloads_opened_once', len(pin_payload)==19 and all(READS[v['path']]==1 for v in pin_payload.values()))
    check('frozen_61_source_partition', set(api.source_ids)==set(contract['expected_sources']) and len(api.month_ids)==56 and len(api.reference_ids)==5)
    packet,qs = make_packet(api,mod,cases)
    p = api.prepare(packet)
    main = run(api,p,qs)
    keys = {(sid,q['period_id'],pid,'raw') for sid in contract['expected_sources'] for q in qs for pid in IDS}
    check('exact_full_244_keys',len(main)==244 and set(main)==keys)
    check('all_output_types_and_clocks', all(r['raw_kind']=='float64' and (type(r['raw_value']) is float if r['state']=='FINITE' else r['raw_value'] is None)
           and r['actual_available_at'] is None and r['actual_published_at'] is None
           and (r['latest_input_available_at'] is None or datetime.fromisoformat(r['latest_input_available_at']) <= datetime.fromisoformat(r['signal_available_at'])) for r in main.values()))
    DETAILS['main_states'] = dict(Counter(r['state'] for r in main.values()))
    byid = dict(zip(cases['ids'],IDS))
    month_values = {(byid[r['id']],r['month']):r['price_index'] for r in cases['monthly']}
    closes = {(r['security_id'],r['date']): r['values']['closeadj'] for r in packet['rows']}
    dates = [s['date'] for s in packet['sessions']]
    volp = api.prepare(make_packet(api,mod,cases,variant='volume')[0])
    volt = run(api,volp,qs,[VOL])
    hp = api.prepare(make_packet(api,mod,cases,variant='high_null')[0])
    hight = run(api,hp,qs,[H52])
    # Capture intermediate values at the existing statistics call, forwarding untouched.
    captured = []
    original = api.code.rf.MATH.calculate
    def observe(base):
        captured.append(deepcopy(base))
        return original(base)
    api.code.rf.MATH.calculate = observe
    try:
        rmt = run(api,p,qs,RMAX[:1])
    finally:
        api.code.rf.MATH.calculate = original
    check('observed_four_real_ARTIFICIAL_RF_kernel_calls',len(captured)==4 and len(rmt)==4)
    for pos,x in enumerate(cases['expected']):
        pid = byid[x['id']]
        period = x['period']
        sid = x.get('source')
        name = f'C58_{pos}_{sid or x["role"]}_{pid}_{period}'
        if not sid:
            q_i = PERIODS.index(period)
            j = IDS.index(pid)
            base = captured[2*q_i+j]
            selected = [z['original_date'] for z in base]
            pct = F(x['rf_percent'])
            native = float(pct)/100/21
            check(name,len(base)==15 and all(z['ret_exc']==z['ret']-native for z in base)
                  and selected==[z['date'] for z in cases['ff3_boolean_mask'] if z['date'][:7].replace('-','')==period and z['market_nonmissing']],
                  {'proxy_native_hex':native.hex(),'proxy_ideal':x['daily_proxy_exact'],'selected':len(base)})
            continue
        k = sid,period,pid,'raw'
        r = (volt if sid==VOL else hight if sid==H52 else main)[k]
        if 'state' in x:
            check(name,r['state']==x['state'] and r['raw_value'] is None,r.get('reason'))
            continue
        ideal = F(x['exact'])
        candidates = {float(ideal)}
        i = mnum(period)
        if sid == JKP:
            # JKP31 monthly.py:9-13 uses two consecutive return ratios,
            # each rounded before multiplying, rather than dividing rebuilt RI levels.
            a,b,c = (month_values[pid,mlabel(i-lag)] for lag in (3,2,1))
            candidates.add((1.0+rounded_ratio(b,a))*(1.0+rounded_ratio(c,b))-1.0)
        elif sid == MOM:
            power = 1.0
            for lag in range(1,12):
                a,b=[month_values[pid,mlabel(i-lag-d)] for d in (0,1)]
                power *= 1.0+rounded_ratio(a,b)
            candidates.add(power-1.0)
        elif sid in RMAX:
            ds = [z['date'] for z in cases['ff3_boolean_mask'] if z['date'][:7].replace('-','')==period and z['market_nonmissing']]
            returns = [rounded_ratio(closes[pid,d],closes[pid,dates[dates.index(d)-1]]) for d in ds]
            candidates.add(max(returns) if sid==RMAX[0] else float(sum(map(F,sorted(returns)[-5:])))/5)
        elif sid == VOL:
            value_by_month = {r['month']:r['observed_volume'] for r in cases['monthly'] if byid[r['id']]==pid}
            xs = [float(mnum(m)+1) for m in x['fit_months']]
            ys = [float(value_by_month[m]) for m in x['fit_months']]
            mean = float(F(sum(value_by_month[m] for m in x['mean_months']),len(x['mean_months'])))
            # Derive float rounding of the finite OLS path using exactly summed
            # rational products of rounded deviations, independent of production fsum.
            cx = float(sum(map(F,xs)))/len(xs)
            cy = float(sum(map(F,ys)))/len(ys)
            num = float(sum(F((a-cx)*(b-cy)) for a,b in zip(xs,ys)))
            den = float(sum(F((a-cx)**2) for a in xs))
            candidates.add(num/den/mean)
            detail = r.get('details',{})
            check(name+'_exact_two_axis_windows',[s.replace('-','') for s in detail.get('ols_months',[])]==x['fit_months']
                  and [s.replace('-','') for s in detail.get('mean_months',[])]==x['mean_months'],detail.get('status'))
        numeric(name,r,ideal,candidates)
        if sid==H52:
            check(name+'_version_unit_scope',r['project_version']=='HIGH52_REGISTERED_ADJUSTED_P_SUBEXPRESSION_FIXEDCASE_v1'
                  and r.get('native_component_project_version')=='OSAP_HIGH52_ALREADY_SPLIT_ADJUSTED_P'
                  and r['unit_basis']=='DIMENSIONLESS_PRICE_RATIO')
    # Partition both independent axes, source partition and reverse period order.
    pieces = {}
    for q in reversed(qs):
        for pid in reversed(IDS):
            request = [dict(q,output_ids=[pid])]
            for sources in (list(api.reference_ids), list(api.month_ids)):
                pieces.update(run(api,p,request,sources))
    different = [k for k in keys if comparable(pieces[k])!=comparable(main[k])]
    check('bitwise_presence_clock_unit_locator_after_period_id_source_chunks',not different,different)
    appended_packet,_ = make_packet(api,mod,cases,future=True)
    extended = api.prepare(appended_packet)
    extended_rows = run(api,extended,qs)
    different = [k for k in keys if comparable(extended_rows[k])!=comparable(main[k])]
    check('extreme_future_does_not_change_prior_scope_or_locators',extended.input_hash!=p.input_hash and not different,different)
    future_locators=[k for k,r in extended_rows.items() if any('2021-05-04' in str(v) for v in r.get('dependency_locators',[]))]
    check('no_future_locator_in_prior_outputs',not future_locators,future_locators)
    unknownp = api.prepare(make_packet(api,mod,cases,variant='unknown_price')[0])
    gap = run(api,unknownp,qs[-1:],[MOM,JKP])
    check('missing_exact_month_endpoint_not_zero_or_previous_observation',
          all(gap[sid,'202104',IDS[1],'raw']['state']=='HELD' and gap[sid,'202104',IDS[1],'raw']['raw_value'] is None for sid in [MOM,JKP]),
          {sid:gap[sid,'202104',IDS[1],'raw'].get('reason') for sid in [MOM,JKP]})
    for mode in ('known_false','unknown_rf','too_late'):
        packet_change = deepcopy(packet)
        if mode == 'known_false':
            item = next(r for r in packet_change['reference']['ff3']['rows'] if r['date'].startswith('2021-04') and r['market_nonmissing'])
            item['market_nonmissing'] = False
            out = run(api,api.prepare(packet_change),qs[-1:],RMAX[:1])
            state = 'SOURCE_NULL'
        elif mode == 'unknown_rf':
            next(r for r in packet_change['reference']['rf']['rows'] if r['month']=='202104').update(state='UNKNOWN',value=None)
            out = run(api,api.prepare(packet_change),qs[-1:],RMAX[:1])
            state = 'HELD'
        else:
            for r in packet_change['rows']:
                if r['date']==qs[-1]['observation_endpoint']:
                    r['assumed_available_at']=stamp('2021-05-04')
            out = run(api,api.prepare(packet_change),qs[-1:],['OSAP:2026.10:Price'])
            state = 'HELD'
        check(mode, all(r['state']==state and r['raw_value'] is None for r in out.values()),
              [{'state':r['state'],'reason':r.get('reason'),'held':r.get('held_reasons')} for r in out.values()])
    for field in ['income_statement','forward_return','label']:
        wrong = dict(packet,**{field:[]})
        rejected('foreign_field_'+field,lambda:api.prepare(wrong),'EXACT_ARTIFICIAL_PACKET_SCHEMA')
    rejected('REAL_origin_rejected',lambda:api.prepare(dict(packet,origin='REAL')),'EXACT_ARTIFICIAL_PACKET_SCHEMA')
    wrong=deepcopy(packet)
    wrong['units']['close']='USD_PER_EVENT_DATE_SHARE'
    rejected('reject_nominal_P_substitution',lambda:api.prepare(wrong),'EXACT_PRICE_VOLUME_ROLE_UNITS')
    scope = api.bind(p,qs,[H52])
    altered=deepcopy(scope)
    altered['expected_keys'].pop()
    rejected('scope_mutation',lambda:api.calculate(p,altered),'EXACT_SCOPE')
    changed = p.raw[IDS[0],qs[0]['observation_endpoint']]
    initial = changed['close']
    changed['close'] = 42.0
    rejected('prepared_cell_mutation',lambda:api.calculate(p,scope),'PREPARED_INPUT_MUTATED')
    changed['close'] = initial
    packet_original = packet['rows'][0]['values']['close']
    packet['rows'][0]['values']['close'] = 1e10
    check('caller_object_mutation_does_not_modify_prepared_copy',p.current_binding()==p.prepared_hash)
    packet['rows'][0]['values']['close'] = packet_original
    # Mutating the raw object in place is caught above. Test whether replacing
    # a prepared daily entry with the same date can evade the content check.
    vl_scope = api.bind(p,qs[:1],[VOL])
    seq = p.daily[IDS[0]]
    j = next(i for i,row in enumerate(seq) if row['date']==qs[0]['observation_endpoint'])
    original_day = seq[j]
    seq[j] = dict(original_day,volume=original_day['volume']+1000000.0)
    try:
        before_hash = p.current_binding()
        out = run(api,p,qs[:1],[VOL])
        before = main[VOL,'201912',IDS[0],'raw']['raw_value']
        after = out[VOL,'201912',IDS[0],'raw']['raw_value']
        check('prepared_daily_same_date_record_replacement_rejected', False,
              {'accepted':True,'binding_unchanged':before_hash==p.prepared_hash,
               'old':before,'new':after,'changed_calculation':before!=after,
               'position':original_day['date']})
    except (ValueError,TypeError) as e:
        check('prepared_daily_same_date_record_replacement_rejected','PREPARED_INPUT_MUTATED'in str(e),str(e))
    finally:
        seq[j] = original_day
    lp,vals,lq = long_packet(packet)
    longrows = run(api,api.prepare(lp),lq,list(api.code.month_plan['long11']))
    check('long_component_actual_finite_for_11_profiles',len(longrows)==11 and all(r['state']=='FINITE'for r in longrows.values()))
    r = longrows[LONG,'202212',IDS[0],'raw']
    lags = list(range(191,240,12))
    terms = [F(vals[287-lag])/F(vals[286-lag])-1 for lag in lags]
    native_terms = [rounded_ratio(vals[287-lag],vals[286-lag]) for lag in lags]
    numeric('long_independent_OSAP_selected_five_annual_lags',r,sum(terms)/5,{float(sum(terms)/5), float(sum(map(F,native_terms)))/5})
    check('all_public_bootstrap_still_once_after_calls',all(READS[v['path']]==1 for v in pin_payload.values()))
    DETAILS['publication_status'] = 'ASSUMED_ONLY_PUBLIC_ARTIFICIAL'
    DETAILS['C58_projection'] = 'ARTIFICIAL IDs, RF levels scaled to matching monthly predecessor without changing returns, known-null High52 separate lane, absent-volume separate lane, synthetic closing day retained.'

if __name__ == '__main__':
    start=time.monotonic()
    print(json.dumps({'stage':'START_ARTIFICIAL_QA','pid':os.getpid()}),flush=True)
    try:
        verify()
    except Exception:
        import traceback
        DETAILS['exception'] = traceback.format_exc()
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)
    bad = [x for x in CHECKS if not x['pass']]
    exit_code = 2 if bad or 'exception' in DETAILS or rss>1024**3 else 0
    output = {'status':'ISSUES' if exit_code else 'PASS_ARTIFICIAL_SCOPE','pid':os.getpid(),'exit':exit_code,
              'checks':len(CHECKS),'failure_names':[x['name'] for x in bad],'details':DETAILS,
              'RSS_peak_bytes':rss,'explicit_control_fullfile_open_bytes':PUBLIC_BYTES,
              'elapsed_seconds':time.monotonic()-start,'real_body_reads':0,'old_results_reads':0}
    for name,value in [('result',output),('checks',CHECKS),('read_ledger',{'conservative_python_audit_open_bytes':PUBLIC_BYTES,'opens':dict(READS),'native_library_reads':'Runtime imports outside task control ledger; no numeric reader used'})]:
        with (H/f'{os.environ.get("C59_ATTEMPT","")}{name}.json').open('x') as f:
            json.dump(value,f,ensure_ascii=False,indent=2,default=str)
    print(json.dumps(output,ensure_ascii=False,default=str),flush=True)
    sys.exit(exit_code)
