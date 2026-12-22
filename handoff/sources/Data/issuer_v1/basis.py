"""Discrete identifier, split, unit and date checks. No scoring, trading, or estimation of returns."""
from issuer_v1.publish import *
from fractions import Fraction
from decimal import localcontext
from datetime import timedelta
FAQ='75de3b8d4d8dbf3557c360fcf8a645ea733f26c65b87768c62ffad522222859d'
EXAMPLE='67edae1965c57bbdde359c8df7af055c5d9c23eccfe4fbbfb37cf9205a39849c'
def example(src):
    note=src.read(BASE/'public-example.json',EXAMPLE)
    manual=text(src.pin(DEFS.parent/'source_docs/docs_faqs.html',FAQ).read_bytes())
    require('VolumeUnadj = Volume * Close / CloseUnadj' in manual,'source formula')
    f=Fraction
    factor=note['split_new_shares_per_old']
    result=f(note['volume'])*f(note['close'])/f(note['closeunadj'])
    by_action=f(note['volume'])/factor
    require(by_action==f(note['stated_shares'])!=result and abs(result-by_action)>187 and abs(result-by_action)<188,'printed volume counterexample')
    return dict(public_example_sha256=EXAMPLE,source=note['source'],date=note['session'],inferred_formula_shares=str(result),
               implied_by_split_shares=str(by_action),difference_shares=str(result-by_action),actual_tape_shares=None,
               rounding_policy_unverified=True,do_not_use_for_actual_liquidity=True)
def event_pairs(label,announcements,wire):
    require(len(wire)==len(announcements) and len(wire)==len(set((row[0],row[1]) for row in wire)),'event denominator')
    pending=list(announcements)
    results=[]
    for d,k,raw in wire:
        require('2019-10-31'<=d<='2020-11-27' and k in ('dividend','split') and raw,'event window')
        x=Decimal(raw)
        require(x.is_finite() and x>0,'event units')
        def linked(v):
            if v['symbol']!=label:return False
            if k=='split':return v['kind']=='split' and v['first_adjusted_trade']==d and v['new_per_old']==x
            if v['kind']!='cash' or not v['declared']<d<v['record'] or x!=Decimal(v['normalized_usd_per_share']):return False
            return v['issuer_ex_date']==d if v['issuer_ex_date'] is not None else True
        r=only((row for row in pending if linked(row)),'nonunique or inconsistent declaration')
        pending.remove(r)
        explicit=k=='split' or r['issuer_ex_date'] is not None
        # A unique interval is not ex-date verification. Do not return the vendor's raw day, amount or name.
        results.append(dict(announcement_sha256=sha(encode(r)),declared=r['declared'],kind=r['kind'],amount_basis_match=True,
             date_evidence='first_split_trade' if k=='split' else ('issuer_ex_date' if explicit else 'within_declaration_record_interval_only'),
             date_independently_matched=explicit,actual_entitlement=None,source_row_sha256=sha(encode([label,d,k,raw])),
             first_public_at=None,first_historical_receipt=None,ex_date_certified_for_signal=False))
    require(not pending,'unmatched public event')
    return results
def expected_basis(ticker,day,split):
    return split['new_per_old'] if ticker==split['symbol'] and day<split['first_adjusted_trade'] else 1
def cells(ticker,bar,days,split):
    require([r[0] for r in bar]==days and len(set(days))==len(days) and days[0]=='2019-10-31' and days[-1]=='2020-11-27','trading-day coverage')
    checks=[]
    for row in bar:
        d,o,h,l,c,volume,ca,unadj,last=row
        require(last and isinstance(last,str) and re.fullmatch(r'\d{4}-\d{2}-\d{2}',last),'vintage tag')
        op,hi,lo,cl,v,adj,original=vals=tuple(Decimal(x) for x in row[1:-1])
        require(all(t.is_finite() and t>0 for t in vals) and lo<=min(op,cl)<=max(op,cl)<=hi,'OHLCV geometry')
        multiplier=expected_basis(ticker,d,split)
        f=Fraction
        delta=f(cl)*multiplier-f(original)
        require(abs(delta) in (f(0),f(1,500)) and (multiplier==4 or not delta),'unexplained price discrepancy')
        # Exact rational comparisons. No price substitutions, tolerances or actual-share reconstruction.
        by_ratio=f(v)*f(cl)/f(original)
        by_split=f(v)/multiplier
        exact=not delta
        require((by_ratio==by_split)==exact and by_split.denominator==1,'volume basis')
        checks.append(dict(date=d,source_row_sha256=sha(encode([ticker,*row])),split_count=multiplier,exact_scaling=exact,
             residual_in_unadjusted_usd_per_share=str(delta),half_thousandth_after_split=abs(delta/multiplier)==f(1,2000),
             price_inferred_volume_equals_split_implied=by_ratio==by_split,inferred_volume_integral=by_ratio.denominator==1,
             actual_unadjusted_volume=None,quote_independently_verified=False,source_updated_after_observation=last>d))
    return checks
def check_lane(a,bars,events,days,sessions,checks,announcements):
    need=a['input_sessions']
    obs=a['observation']
    lock=datetime.fromisoformat(a['planned_lock'])
    lockdate=lock.date().isoformat()
    require(lock==sessions[lockdate][1]+timedelta(seconds=1) and lockdate in days and need[-1]<=obs<=lockdate,'calendar lock')
    monthly=a['basis']=='closeadj'
    last=[x for x in days if x<=obs]
    planned=list({d[:7]:d for d in last}.values())[-13:-1] if monthly else last[-11:]
    require(planned==need and len(need)==(12 if monthly else 11) and (monthly or a['basis']=='close'),'scheduled window')
    copied=[(*r[:7],r[8]) for r in bars if r[0] in need]
    ew=[r for r in events if need[0]<=r[0]<=lockdate]
    require(len(copied)==len(need) and sha(encode(copied))==a['sha256_input_rows'] and sha(encode(ew))==a['sha256_event_rows'],'personal row identity')
    require(dict(Counter('cash_distribution' if z[1]=='dividend' else 'split' for z in ew))==a['observed_events'],'action window')
    require(all(a[k] is None for k in ('first_public_at','historical_first_received_at','signal_available_at','historical_available_at'))
            and a['eligible'] is False and a['hold']==a['exit']=='undetermined','purpose')
    edge=[r['date'] for r in checks if r['date'] in need and not r['exact_scaling']]
    window=[r for r in checks if need[0]<=r['date']<=lockdate]
    schedule=[]
    for e in announcements:
        if e['declared']>lockdate:continue
        roles=['declared','record']+(['payable','issuer_ex_date'] if e['kind']=='cash' else ['effected','first_adjusted_trade'])
        if not any(e.get(k) and e[k]>=need[0] for k in roles):continue
        phase={k:('unknown' if not e.get(k) else 'before_input' if e[k]<need[0] else 'in_input_span' if e[k]<=need[-1]
                  else 'after_input_to_cutoff' if e[k]<=lockdate else 'later_schedule_only') for k in roles}
        # A future date in an issuer notice is a schedule only. The private row and outcome are never propagated here.
        schedule.append(dict(kind=e['kind'],declared=e['declared'],date_roles=phase,entitlement=None,payment_verified=None))
    return dict(rule=a['rule'],definition=a['version'],input_field=a['basis'],observation=obs,required=len(need),
        input_dates=need,cutoff_ny=sessions[lockdate][1].isoformat(),cutoff_utc=sessions[lockdate][1].astimezone(timezone.utc).isoformat(),
        lock_plan=a['planned_lock'],lock_utc=lock.astimezone(timezone.utc).isoformat(),rows_to_cutoff=len(window),
        bar_hash_matches_personal=True,event_hash_matches_personal=True,archive_input_hash=a['sha256_input_rows'],
        archive_event_hash=a['sha256_event_rows'],events_in_archive=a['observed_events'],issuer_calendar_diagnostics=schedule,
        split_close_nonidentity_dates=edge,split_close_nonidentity_is_not_closeadj_test=monthly,source_consistent_arithmetic_only=True,
        actual_availability=None,signal_available_at=None,eligible=False,hold='undetermined',exit='undetermined')
