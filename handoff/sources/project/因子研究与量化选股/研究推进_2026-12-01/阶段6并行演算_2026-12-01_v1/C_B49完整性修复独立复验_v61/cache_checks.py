"""Additional C61 checks called by the frozen C59 harness adaptation."""
from copy import deepcopy
from datetime import datetime

HL = 'JKP-EXT251:rvolhl_21d'
RF = 'JKP153:rmax1_21d'
VOL = 'OSAP:2026.10:VolumeTrend'


def regress(api, packet, qs, main, run, comparable, check):
    pid, other = packet['ids']
    earlier, later = ([dict(q, output_ids=[pid])] for q in qs)
    sources = [HL, RF]
    p = api.prepare(packet)
    check('C61_cold_memos_empty', not p.hl_daily and not p._rf.gate_cache and p.hl_calls == 0)

    def agrees(rows):
        return all(comparable(r)==comparable(main[k]) for k,r in rows.items())

    before = run(api,p,earlier,sources)
    first_key, = p._rf.gate_cache
    check('C61_cold_values_and_cache_fill', agrees(before) and p.hl_calls==1 and
          p.hl_daily[pid][0]==earlier[0]['observation_endpoint'] and len(p._rf.gate_cache)==1)
    first_hl = p.hl_daily[pid]
    first_rf = p._rf.gate_cache[first_key]
    again = run(api,p,earlier,sources)
    check('C61_warm_cache_actually_reused', agrees(again) and p.hl_calls==1 and
          p.hl_daily[pid] is first_hl and p._rf.gate_cache[first_key] is first_rf)
    after = run(api,p,later,sources)
    check('C61_later_extends_HL_and_RF', agrees(after) and p.hl_calls==2 and
          p.hl_daily[pid][0]==later[0]['observation_endpoint'] and len(p._rf.gate_cache)==2)
    check('C61_early_after_extend', agrees(run(api,p,earlier,sources)) and p.hl_calls==2)
    reverse = api.prepare(packet)
    check('C61_late_then_early_same_cold_values', agrees(run(api,reverse,later,sources)) and
          agrees(run(api,reverse,earlier,sources)) and reverse.hl_calls==1 and len(reverse._rf.gate_cache)==2)
    combined = run(api,p,qs,[HL,RF])
    check('C61_two_security_memos_and_scopes_agree', agrees(combined) and set(p.hl_daily)=={pid,other})

    def negative(expected_message, call):
        try:
            call()
        except (ValueError, TypeError) as ex:
            return expected_message in str(ex), str(ex)
        return False, 'accepted'

    def mutation(name, source, change, restore):
        scope = api.bind(p,earlier,[source])
        change()
        try:
            old, old_e = negative('PREPARED_INPUT_MUTATED',lambda:api.calculate(p,scope))
            rebound, new_e = negative('PREPARED_INPUT_MUTATED',lambda:api.bind(p,earlier,[source]))
            check(name+'_old_scope',old,old_e)
            check(name+'_rebind',rebound,new_e)
        finally:
            restore()
        check(name+'_restored',agrees(run(api,p,earlier,[source])))

    seq = p.daily[pid]
    i = next(j for j,r in enumerate(seq) if r['date']==earlier[0]['observation_endpoint'])
    original = seq[i]
    mutation('C59_daily_same_date_replacement',VOL,
             lambda:seq.__setitem__(i,dict(original,volume=original['volume']+1e6)),
             lambda:seq.__setitem__(i,original))
    entry = next(r for r in p.hl_daily[pid][1] if r['date'].startswith('2019-12') and r['sigma'] is not None)
    old_sigma = entry['sigma']
    mutation('C60_HL_cache_leaf',HL,lambda:entry.update(sigma=old_sigma+1),lambda:entry.update(sigma=old_sigma))
    cache = p._rf.gate_cache
    original_gate = cache[first_key]
    changed_gate = deepcopy(original_gate)
    changed_gate['periods'][0]['research_use_not_before'] = '2099-01-04T21:00:00+00:00'
    changed_gate['status'] = 'C61_ARTIFICIAL_FAIL'
    mutation('C60_RF_gate_cache_verdict_and_clock',RF,
             lambda:cache.__setitem__(first_key,changed_gate),lambda:cache.__setitem__(first_key,original_gate))
    idx = p._rf.index
    old_i = idx['2019-12-10']
    mutation('C60_RF_date_index',RF,lambda:idx.__setitem__('2019-12-10',old_i+1),lambda:idx.__setitem__('2019-12-10',old_i))
    for name in ('input_hash','reference_hash'):
        prior=getattr(p,name)
        mutation('C60_provenance_'+name,RF,lambda:setattr(p,name,'a'*64),lambda:setattr(p,name,prior))
    mutation('C60_extra_unsealed_HL_key',HL,lambda:p.hl_daily.__setitem__('ARTIFICIAL:OTHER',p.hl_daily[pid]),lambda:p.hl_daily.pop('ARTIFICIAL:OTHER'))
    mutation('C60_removed_RF_cache_key',RF,lambda:cache.pop(first_key),lambda:cache.__setitem__(first_key,original_gate))
    idx_clock = p._rf.session_timeline
    mutation('C60_RF_gate_calendar_rebound',RF,lambda:setattr(p._rf,'session_timeline',idx_clock[:-1]),lambda:setattr(p._rf,'session_timeline',idx_clock))

    deps, score, purpose, route = first_key
    low_level=p._rf.time
    invalid_route=low_level.evaluate_time(deps,score,purpose=purpose,route_id='C61_WRONG_ROUTE')
    invalid_purpose=low_level.evaluate_time(deps,score,purpose='C61_WRONG_PURPOSE',route_id=route)
    check('C61_RF_cache_keys_partition_purpose_and_route',
          purpose==low_level.PURPOSE and route==low_level.ROUTE and
          invalid_route['status']=='BLOCKED_UNAPPROVED_ROUTE' and
          invalid_purpose['status']=='BLOCKED_PURPOSE_STRICT_AS_PUBLISHED_OR_LIVE_NOT_APPROVED' and
          cache[deps,score,purpose,'C61_WRONG_ROUTE'] is invalid_route and
          cache[deps,score,'C61_WRONG_PURPOSE',route] is invalid_purpose and
          cache[first_key] is original_gate and agrees(run(api,p,earlier,[RF])),
          {'approved':original_gate['status'],'wrong_route':invalid_route['status'],'wrong_purpose':invalid_purpose['status']})
    r = next(iter(run(api,p,earlier,[RF]).values()))
    check('C61_RF_emitted_clock_matches_approved_cache',
          r['research_use_not_before']==original_gate['research_use_not_before'] and
          r['economic_dependency_end']==original_gate['economic_dependency_end'] and
          datetime.fromisoformat(r['latest_input_available_at'])<=datetime.fromisoformat(score))
    late = deepcopy(packet)
    rf = next(x for x in late['reference']['rf']['rows'] if x['month']=='201912')
    rf['assumed_available_at']='2020-01-03T21:00:00+00:00'
    q=api.prepare(late)
    late_row=next(iter(run(api,q,earlier,[RF]).values()))
    check('C61_RF_late_required_clock_held_and_not_old_cache',
          late_row['state']=='HELD' and late_row['raw_value'] is None and
          any('INPUT_CLOCK_REJECT:RF:2019-12' in why for why in late_row['held_reasons']) and
          agrees(run(api,p,earlier,[RF])),late_row['held_reasons'])
