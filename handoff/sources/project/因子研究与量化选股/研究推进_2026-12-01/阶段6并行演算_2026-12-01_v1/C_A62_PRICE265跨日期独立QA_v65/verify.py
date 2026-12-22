"""Independent public/artificial acceptance of the frozen A62 selected routes."""
from collections import Counter
from copy import deepcopy
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, localcontext
from fractions import Fraction
from hashlib import sha256
from pathlib import Path
from types import ModuleType
import json
import math
import os
import resource
import sys
import time
import traceback

HERE = Path(__file__).resolve().parent
NUM = HERE.parent
PROJECT = NUM.parents[1]
TARGET = NUM / 'A_PRICE265跨日期人工供给_v62'
TARGET_SHA = 'cb07e3034c4b8f2631b4dbafeaee16efba9ba17adbc96ea9604bee52e60070b1'
CHECKS, OPENS, DETAILS = {}, [], {}
PUBLIC = None
INITIAL = {TARGET / name for name in ['delivery_manifest.json', 'scoped.py']}
INITIAL.update(NUM / folder / 'delivery_manifest.json' for folder in (
    'C_REAL价格265共享接入_v44', 'C_有限窗口135共享上下文_v39', 'C_蜡烛61共享上下文_v41',
    'B_递归77共享上下文_v28', 'D_REAL统一计算入口_v46', 'B_最终计算组合入口候选_v46',
    'B_正式范围八类最小适配审计_v47', 'C_横截面时序组合计算_v2'))
USED = 0
UNITS = dict.fromkeys(('open', 'high', 'low', 'close'), 'USD_PER_SNAPSHOT_SPLIT_SHARE')
UNITS.update(volume='SNAPSHOT_SPLIT_SHARES', closeadj='VENDOR_DISTRIBUTION_ADJUSTED_USD_INDEX',
             closeunadj='USD_PER_EVENT_DATE_SHARE')
IDS = ['ARTIFICIAL:C65_MICA', 'ARTIFICIAL:C65_BASALT']
EARLY, LATE = '2017-12-27', '2018-05-18'
HIKKAKE = 'TALIB::CDLHIKKAKE'
RSI, STC = 'TALIB::RSI', 'TALIB::STC'
SMA, EMA, MOM, ROC = ('TALIB::'+x for x in ('SMA','EMA','MOM','ROC'))


def observe(event, args):
    global USED
    if event not in ('open', 'ctypes.dlopen') or not isinstance(args[0], (str, bytes, os.PathLike)):
        return
    path = Path(os.fsdecode(args[0])).resolve()
    if not path.is_relative_to(PROJECT) or path.is_relative_to(HERE):
        return
    listed = path in INITIAL or PUBLIC is not None and path in PUBLIC.pins
    forbidden = path.suffix not in {'.py','.json','.dylib','.c','.md','.so','.csv','.txt'} or any(
        word in path.name.lower() for word in ('dependency_windows','artificial_outputs','typed_beta','incident','label'))
    if not listed or forbidden:
        raise RuntimeError(f'C65_UNLISTED_PUBLIC_READ: {path}')
    size = path.stat().st_size
    USED += size
    OPENS.append(dict(path=str(path), bytes=size, event=event))
    if USED > 64*2**20:
        raise ValueError('C65_CONTROL_CAP')


def mark(name, ok, evidence=None):
    CHECKS[name] = dict(ok=bool(ok), evidence=evidence)


def reject(name, call, token):
    try:
        call()
    except ValueError as error:
        mark(name, token in str(error), str(error))
    else:
        mark(name, False, 'accepted')


def at(day):
    return datetime.combine(day, datetime.min.time(), tzinfo=timezone.utc).replace(hour=20).isoformat()


def axis(first, last):
    d, stop = map(date.fromisoformat, (first, last))
    sessions = []
    while d <= stop or not sessions or len(sessions) == 1:
        if d.weekday() < 5:
            sessions.append(d)
        d += timedelta(days=1)
    while d.weekday() >= 5:
        d += timedelta(days=1)
    return [dict(date=a.isoformat(), close_at=at(a), ready_at=at(b))
            for a,b in zip(sessions, [*sessions[1:],d])]


def values(j,i,affine):
    close = 73 + j * 9 + i/8 if affine else 50+j*13+i/16+((i*i+3*i+5*j)%31)/32
    op = close +(i%7-3)/16
    return dict(open=op, high=max(op,close)+1.5, low=min(op,close)-1.25, close=close,
                closeadj=close*1.5, closeunadj=close*2.0, volume=float(250+((i*29+j*7)%59)**2))


def packet(first='2017-10-09', last='2018-05-21', *, affine=False, future=False):
    calendar = axis(first,last)
    lookup = {c['date']:i for i,c in enumerate(calendar)}
    pattern = {}
    if LATE in lookup:
        t = lookup[LATE]
        candles = [(44,52,39,45),(44,49,42,45),(45,48,41,44),(47,53,43,50)]
        pattern.update(dict(zip(range(t-3,t+1),candles)))
    rows = []
    for j,sid in enumerate(IDS):
        for i,c in enumerate(calendar):
            vals = values(j,i,affine)
            if j==0 and i in pattern:
                o,h,l,v = pattern[i]
                vals.update(open=o,high=h,low=l,close=v,closeadj=v*1.5,closeunadj=v*2.)
            if future and c['date'] > LATE:
                vals = {f: v * 256 for f,v in vals.items()}
            fields = {f:dict(value=float(v),state='VALID',source_field='stocks.'+f,unit=UNITS[f],
                              available_at=c['ready_at'],locator=f'{sid}:{c["date"]}:{f}')
                      for f,v in vals.items()}
            rows.append(dict(security_id=sid,index=i,observed=True,fields=fields))
    return dict(origin='ARTIFICIAL',snapshot='ARTIFICIAL_C65_INDEPENDENT',
                calendar_id='ARTIFICIAL_C65_WEEKDAYS',ids=list(IDS),calendar=calendar,rows=rows,schedules=[])


def requests(p, days=(EARLY,LATE), ids=None):
    ix = {c['date']:c['ready_at'] for c in p['calendar']}
    return [dict(period_id=d,observation_endpoint=d,signal_at=ix[d],output_ids=list(ids or IDS)) for d in days]


def key(r):
    return r['source_id'], r['period_id'], r['security_id'], r['component_id']


def stable(rows):
    return {key(r):{k:v for k,v in r.items() if k!='input_hash'} for r in rows}


def series(p,sid,d,f):
    t = next(i for i,c in enumerate(p['calendar']) if c['date']==d)
    return [Fraction(r['fields'][f]['value']) for r in p['rows'] if r['security_id']==sid and r['index']<=t]


def rsi14(q):
    delta = [b-a for a,b in zip(q,q[1:])]
    gains = sum(max(d,0) for d in delta[:14])/14
    losses = sum(max(-d,0) for d in delta[:14])/14
    for d in delta[14:]:
        gains = (13*gains+max(d,0))/14
        losses = (13*losses+max(-d,0))/14
    return Fraction(50) if not gains+losses else 100*gains/(gains+losses)


def verify():
    global PUBLIC
    sys.addaudithook(observe)
    raw= (TARGET/'delivery_manifest.json').read_bytes()
    assert sha256(raw).hexdigest()==TARGET_SHA
    mf={r['relative_path']:r for r in json.loads(raw)['files']}
    mark('frozen_manifest_and_16_stats',len(mf)==16 and all((TARGET/f).stat().st_size==r['bytes'] for f,r in mf.items()))
    source = (TARGET/'scoped.py').read_bytes()
    assert sha256(source).hexdigest()==mf['scoped.py']['sha256']
    module = ModuleType('c65_frozen_a62')
    module.__file__ = str(TARGET/'scoped.py')
    exec(compile(source,module.__file__,'exec'), vars(module))
    original_init = module.PublicInputs.__init__

    def register(obj):
        global PUBLIC
        original_init(obj)
        PUBLIC = obj

    module.PublicInputs.__init__ = register
    api = module.API()
    module.PublicInputs.__init__ = original_init
    p = packet()
    original_packet_hash = module.digest(p)
    prepped = api.prepare(p)
    schedules = requests(p)
    calculate = lambda x, qs, selected=None: api.calculate(x, api.bind(x, qs, selected))
    rows = calculate(prepped,schedules)
    keyed = {key(r):r for r in rows}
    expected_keys={(sid,d,security,c) for sid,rec in api.catalog.items() for d in (EARLY,LATE)
                   for security in IDS for c in rec['components']}
    mark('265_sources_316_components_1264_exact_keys',len(api.catalog)==265 and len(rows)==len(keyed)==len(expected_keys)==1264 and keyed.keys()==expected_keys)
    locators = {f['locator']:f['available_at'] for r in p['rows'] for f in r['fields'].values()}
    states=Counter(r['status'] for r in rows)
    semantic_errors=[]
    for r in rows:
        rec=api.catalog[r['source_id']]
        d=r['period_id']
        sid=r['security_id']
        kind=rec['raw_kind_contract']
        kind=kind[r['component_id']] if isinstance(kind,dict) else kind
        kind={'float':'float64'}.get(kind,kind)
        leaf=r.get('dependency_locators',[])
        bound=all(k in locators and k.startswith(sid+':') and k.split(':')[2]<=d for k in leaf)
        clock=max((locators[k] for k in leaf),default=None) if bound else False
        ok=(r['origin']=='ARTIFICIAL' and r['score'] is None and r['observation_endpoint']==d and
            r['source_version']==rec['source_version'] and r['project_version']==rec['effective_project_version'] and
            r['parameters']==rec['parameters'] and r['route_id']==api.routes[r['source_id']]['route_id'] and
            r['scalar_kind']==kind and r['signal_available_at']==next(x['signal_at'] for x in schedules if x['period_id']==d)
            and bound and r['latest_input_available_at']==clock and (clock is None or clock<=r['signal_available_at'])
            and (type(r['raw']) is (int if kind=='integer' else float) if r['status']=='FINITE' else r['raw'] is None))
        if not ok: semantic_errors.append(dict(key=key(r),max_locator_clock=clock,latest=r['latest_input_available_at'],state=r['status']))
    mark('all_row_identity_parameters_types_and_exact_locator_clock',not semantic_errors and set(states)=={'FINITE','SOURCE_NULL','HELD'},
         dict(states=dict(states),mismatches=len(semantic_errors),sample=semantic_errors[:12]))
    mark('original_packet_not_mutated',module.digest(p)==original_packet_hash)
    plain = {(a,b,c):row for (a,b,c,_),row in keyed.items() if len(api.catalog[a]['components'])==1}
    preseed = [r for r in rows if r['period_id']==EARLY and api.seeds.get(r['source_id'])=='2018-01-02']
    mark('source_defined_preseed_null_retains_type_and_no_evidence',len(preseed)>150 and all(
        r['status']=='SOURCE_NULL' and r['reason_codes']==['BEFORE_REGISTERED_SEED']
        and r['raw'] is None and not r['dependency_locators'] and r['latest_input_available_at'] is None
        for r in preseed),len(preseed))
    mark('missing_registered_STC_prefix_remains_held',all(
        plain[STC,d,s]['status']=='HELD' and 'DECLARED_SEED_NOT_IN_SUPPLIED_PREFIX' in plain[STC,d,s]['reason_codes']
        and plain[STC,d,s]['seed_identity']['seed_date']=='1997-12-31'
        for d in (EARLY,LATE) for s in IDS))

    def within(r,expected,ulp_budget):
        err=abs(r['raw']-expected) if r['status']=='FINITE' else math.inf
        limit=ulp_budget*math.ulp(max(1.0, abs(expected)))
        return err<=limit,dict(expected=expected,actual=r['raw'],error=None if err==math.inf else err,limit=limit)

    for security in IDS:
        for d in (EARLY,LATE):
            q = series(p,security,d,'close')
            op = series(p,security,d,'open')
            vol = series(p,security,d,'volume')
            prefix = f'{security}_{d}_'
            for sid,answer,budget in [
              (SMA,sum(q[-30:])/30,12),(MOM,q[-1]-q[-11],0),
              (ROC,100*(q[-1]/q[-11]-1),128),('QLIB::KMID',(q[-1]-op[-1])/op[-1],1),
              ('FORMULAIC101:012',((vol[-1]>vol[-2])-(vol[-1]<vol[-2]))*(q[-2]-q[-1]),0)]:
                ok,evidence = within(plain[sid,d,security],float(answer),budget)
                mark(prefix+sid,ok,evidence)
            mean=sum(q[-20:])/20
            variance=sum((value-mean)**2 for value in q[-20:])/20
            with localcontext() as c:
                c.prec=80
                center=Decimal(mean.numerator)/mean.denominator
                sd=(Decimal(variance.numerator)/variance.denominator).sqrt()
                for label,value in [('Upper',center+2*sd),('Middle',center),('Lower',center-2*sd)]:
                    row=keyed['TALIB::BBANDS',d,security,'outReal'+label+'Band']
                    # Source variance uses E[x*x]-E[x]^2. The short fixture has
                    # ordinary prices, but that cancellation costs extra ULPs.
                    ok,evidence=within(row,float(value),2048)
                    mark(prefix+'BBANDS_'+label,ok,evidence)
            if d==LATE:
                start = next(i for i,c in enumerate(p['calendar']) if c['date']=='2018-01-02')
                prefix_values = q[start:]
                alpha = Fraction(2,31)
                beta = 1-alpha
                remaining = len(prefix_values)-30
                ema = (sum(prefix_values[:30])/30)*beta**remaining + sum(
                    alpha*value*beta**(remaining-1-i) for i,value in enumerate(prefix_values[30:]))
                for sid,answer,budget in [(EMA,ema,20),(RSI,rsi14(prefix_values),20)]:
                    r=plain[sid,d,security]
                    ok,evidence=within(r,float(answer),budget)
                    mark(prefix+sid,ok and r['seed_identity']['seed_date']=='2018-01-02'
                         and r['prefix_bars']==len(prefix_values) and len(r['dependency_locators'])==len(prefix_values),evidence)

    late_idx=next(i for i,c in enumerate(p['calendar']) if c['date']==LATE)
    setup=p['calendar'][late_idx-1]['date']
    cand = calculate(prepped,requests(p,(setup,LATE),[IDS[0]]),[HIKKAKE])
    mark('Hikkake_known_setup_is_100_only_confirmed_bar_releases_200',
         [r['raw'] for r in cand]==[100,200] and all(r['scalar_kind']=='integer' and
            r['latest_input_available_at']==r['signal_available_at'] and
            all(l.split(':')[2]<=r['period_id'] for l in r['dependency_locators']) for r in cand),
         [{'date':r['period_id'],'value':r['raw'],'latest':r['latest_input_available_at']} for r in cand])
    altered = deepcopy(p)
    former = next(r for r in altered['rows'] if r['security_id']==IDS[0] and r['index']==late_idx)
    former['fields']['close']['available_at']='2018-05-22T20:00:00+00:00'
    delayed = calculate(api.prepare(altered),requests(p,(setup,LATE),[IDS[0]]),[HIKKAKE])
    mark('confirmation_waits_for_required_late_close',
         delayed[0]['raw']==100 and delayed[1]['raw'] is None and delayed[1]['status']=='HELD' and
         any('DEPENDENCY_CLOCK_REJECT:close' in x for x in delayed[1]['reason_codes']),delayed[1]['reason_codes'])

    sample = [SMA,MOM,ROC,EMA,RSI,STC,HIKKAKE,'TALIB::BBANDS','TALIB::CDLENGULFING',
              'FORMULAIC101:012','QLIB::KMID','TALIB::HT_TRENDMODE','TALIB::FRACTAL','TALIB::SQZMOM']
    sample = [s for s in sample if s in api.catalog]
    desired = [r for r in rows if r['source_id'] in sample]
    reversed_days = [dict(q,output_ids=q['output_ids'][::-1]) for q in reversed(schedules)]
    reordered=calculate(prepped,reversed_days,sample[::-1])
    chunked=[]
    for day_spec in schedules:
        for sid in IDS:
            for part in (sample[:len(sample)//2],sample[len(sample)//2:]):
                chunked += calculate(prepped,[dict(day_spec,output_ids=[sid])],part)
    mark('representatives_order_and_date_id_source_chunks_preserve_raw_metadata',
         len(desired)==len(reordered)==len(chunked) and stable(desired)==stable(reordered)==stable(chunked),
         {'sources':sample,'rows':len(desired)})
    future=packet(last='2018-05-30',future=True)
    extended=api.prepare(future)
    mark('future_append_changes_input_hash_only_for_representatives',
         extended.input_hash!=prepped.input_hash and stable(desired)==stable(calculate(extended,schedules,sample)),
         {'rows':len(desired),'future_added_cells':len(future['rows'])-len(p['rows'])})

    # The eligible seed for the STC project is 1997-12-31. On an affine ramp,
    # the aligned arithmetic-mean seeds match their fixed-lag EMA solutions.
    # MACD is constant and both stochastic ranges are zero, so both states hold 0.
    ramp=packet('1997-12-31','1998-04-20',affine=True)
    r0=api.prepare(ramp)
    final=calculate(r0,requests(ramp,('1998-04-16',)),[STC])
    mark('STC_fixed_seed_affine_exact_zero_with_certificate',len(final)==2 and all(
        r['status']=='FINITE' and r['raw']==0.0 and r['seed_identity']['seed_date']=='1997-12-31'
        and r['certificate'] and r['latest_input_available_at']==r['signal_available_at'] for r in final),
        [dict(security_id=r['security_id'],value=r['raw'],prefix=r.get('prefix_bars')) for r in final])

    old_scope=api.bind(prepped,schedules,[MOM])
    row=prepped.context.rows[IDS[0],late_idx]
    original=row['fields']['close']['value']
    row['fields']['close']['value']=original+5
    try:
        reject('same_coordinate_mutation_old_scope',lambda:api.calculate(prepped,old_scope),'Prepared')
        reject('same_coordinate_mutation_after_rebind',lambda:calculate(prepped,schedules,[MOM]),'Prepared')
    finally:
        row['fields']['close']['value']=original
    prepped.context.cal[late_idx]['ready_at']='2018-05-22T20:00:00+00:00'
    try:reject('calendar_clock_mutation_rejected',lambda:api.calculate(prepped,old_scope),'Prepared')
    finally:prepped.context.cal[late_idx]['ready_at']=schedules[-1]['signal_at']
    changed=deepcopy(old_scope)
    changed['source_hashes'][MOM]='changed'
    reject('scope_source_version_hash_tamper',lambda:api.calculate(prepped,changed),'Scope binding')
    reject('wrong_artificial_security',lambda:api.bind(prepped,[dict(schedules[-1],output_ids=['ARTIFICIAL:OTHER'])],[MOM]),'Invalid')
    reject('early_signal',lambda:api.bind(prepped,[dict(schedules[-1],signal_at=p['calendar'][late_idx]['close_at'])],[MOM]),'precedes')
    reject('duplicate_daily_schedule',lambda:api.bind(prepped,[schedules[-1]]*2,[MOM]),'repeated')
    reject('not_a_daily_observation_key',lambda:api.bind(prepped,[dict(schedules[-1],period_id='201805')],[MOM]),'must use the date')
    reject('full_grid_requires_explicit_missing',lambda:api.prepare(dict(p,rows=p['rows'][:-1])),'Full explicit')
    reject('no_target_field',lambda:api.prepare(dict(p,forward_target=[])),'NO_LABELS')
    reject('real_cannot_enter_artificial_context',lambda:api.prepare(dict(p,origin='REAL')),'ARTIFICIAL_ONLY')
    altered=deepcopy(p)
    required=next(r for r in altered['rows'] if r['security_id']==IDS[0] and r['index']==late_idx)
    peer=next(r for r in altered['rows'] if r['security_id']==IDS[1] and r['index']==late_idx)
    required['fields']['close']['unit']=UNITS['closeunadj']
    peer['fields']['close'].update(value=None,state='SOURCE_NULL')
    narrow=calculate(api.prepare(altered),[schedules[-1]],[MOM,'TALIB::CDLENGULFING'])
    narrow_key={key(r):r for r in narrow}
    mark('role_failure_and_known_null_distinct_both_locally', all(
        next(r for r in narrow if r['source_id']==MOM and r['security_id']==s)['status']==want
        for s,want in zip(IDS,['HELD','SOURCE_NULL'])) and len(narrow_key)==4)
    DETAILS.update(rows=len(rows),sources=len(api.catalog),components=len(expected_keys)//4,states=dict(states),
        endpoints=[EARLY,LATE],ids=IDS,reusable_component_paths=['C39','C41','B28'],
        no_actual_prices_or_old_answers_or_labels=True, artificial_input_sha256=original_packet_hash,
        representative_sources=sample,actual_batch_comparison_rows=len(desired))
    return rows


def save(name,data):
    path=HERE/(os.environ.get('C65_ATTEMPT','')+name+'.json')
    with path.open('x') as fp:
        json.dump(data,fp,indent=2,ensure_ascii=False,default=str,allow_nan=False)


if __name__=='__main__':
    start=time.monotonic()
    print(json.dumps(dict(stage='START',pid=os.getpid())),flush=True)
    try:
        result=verify()
        save('artificial_result',result)
    except Exception:
        DETAILS['exception']=traceback.format_exc()
    rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)
    failures=[k for k,v in CHECKS.items() if not v['ok']]
    status=2 if failures or 'exception' in DETAILS or rss>1024**3 else 0
    report=dict(status='ISSUES' if status else 'PASS_LIMITED_ARTIFICIAL_PRICE265',native_exit=status,pid=os.getpid(),
         checks=len(CHECKS),failed=failures,peak_rss_bytes=rss,control_bytes=USED,elapsed_s=time.monotonic()-start,details=DETAILS)
    save('read_ledger',OPENS)
    save('checks',CHECKS)
    save('result',report)
    print(json.dumps(report,ensure_ascii=False),flush=True)
    sys.exit(status)
