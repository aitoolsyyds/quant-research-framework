"""Long-only unit-share economic wealth replay with explicit event and quote scope.
No order fills, cash-settlement assertions, synthetic prices or implicit CVR zeros.
"""
from datetime import date
import math


def replay_wealth(*, security_id, entry_date, exit_date, entry_price, exit_price,
                  events, quote_basis, policy):
    start=date.fromisoformat(entry_date);end=date.fromisoformat(exit_date)
    if start>=end or not math.isfinite(entry_price) or entry_price<=0:
        raise ValueError('actual positive entry quote and ordered dates required')
    if exit_price is not None and (not math.isfinite(exit_price) or exit_price<=0):
        raise ValueError('supplied exit quote must be positive and finite')
    if policy.get('distribution')!='uninvested_nominal_economic_claim' or not policy.get('policy_id'):
        raise ValueError('explicit economic-claim valuation policy required')
    if policy.get('cash_settlement_assumed') is not False:
        raise ValueError('economic claims cannot imply verified ledger cash settlement')
    shares=1.0;claims=0.0;trace=[];unresolved=[]
    # Cash quantity means eligible CURRENT shares for each initial share, not initial-unit cash.
    # Same-day ordering must come from the event records, never alphabetical type order.
    ordered=sorted(events,key=lambda e:(e['effective_date'],e['sequence']))
    seen=set()
    for event in ordered:
        if event['security_id']!=security_id or not event.get('source_ref'):
            raise ValueError('event security/evidence mismatch')
        when=date.fromisoformat(event['effective_date'])
        if not start < when <= end:
            raise ValueError('event is outside declared unit-holding interval')
        key=(event['effective_date'],event['sequence'])
        if key in seen:raise ValueError('event ordering ambiguous')
        seen.add(key)
        kind=event['event_type'];before=shares
        if kind=='split':
            ratio=event['new_shares_per_old']
            if not math.isfinite(ratio) or ratio<=0:raise ValueError('invalid actual split ratio')
            shares*=ratio
        elif kind=='cash_distribution':
            # Reference-day quantity is externally evidenced. Do not infer ex-date from record date.
            quantity=event['entitled_current_shares_per_initial_share']
            amount=event['cash_per_entitled_share']
            if not event.get('entitlement_basis') or not all(math.isfinite(v) and v>=0 for v in [quantity,amount]):
                raise ValueError('cash entitlement amount/basis incomplete')
            claims+=quantity*amount
        elif kind in ['cash_merger','stock_exchange','CVR','price_scale_unresolved']:
            # Explicitly preserve the need for received-stock valuation, elections and CVR evidence.
            unresolved.append(event['event_id'])
        else:
            raise ValueError('unsupported event type; do not silently ignore')
        trace.append({'event_id':event['event_id'],'event_type':kind,'effective_date':event['effective_date'],
                      'shares_before':before,'shares_after':shares,'economic_claims':claims,
                      'source_ref':event['source_ref']})
    if exit_price is None and shares>0:
        unresolved.append('missing_exit_quote')
    complete=not unresolved
    equity_value=shares*exit_price if exit_price is not None else None
    wealth=equity_value+claims if complete else None
    return {'security_id':security_id,'entry_date':entry_date,'exit_date':exit_date,
            'initial_quantity':1.0,'ending_quantity':shares,'entry_wealth':entry_price,
            'exit_equity_quote_value':equity_value,'uninvested_economic_claim_value':claims,
            'exit_wealth':wealth,'valuation_state':'source_case_complete' if complete else 'unresolved_events',
            'unresolved_event_ids':unresolved,'quote_basis':quote_basis,'policy':policy,'event_trace':trace}


def engineering_return_label(wealth, *, case_id, horizon_months):
    """Arithmetic label deliberately incompatible with the formal label whitelist.
    A source-quote case has no verified factor signal-availability timestamp or universe.
    """
    value=None if wealth['exit_wealth'] is None else wealth['exit_wealth']/wealth['entry_wealth']-1
    return {'case_id':case_id,'security_id':wealth['security_id'],'horizon_months':horizon_months,
            'entry_date':wealth['entry_date'],'exit_date':wealth['exit_date'],
            'entry_wealth':wealth['entry_wealth'],'exit_wealth':wealth['exit_wealth'],
            'forward_return':value,'return_unit':'decimal',
            'label_status':'engineering_quote_basis_only' if value is not None else 'engineering_unresolved',
            'signal_available_at':None,'usage_scope':'engineering_source_arithmetic_not_formal_factor_input',
            'formal_research_input_allowed':False}
