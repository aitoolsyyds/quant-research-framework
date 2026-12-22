"""Data-level action adaptation. No factor, ranking, outcome statistics or raw-data IO.

F = raw close / split-only snapshot close. Cash / F_target; received snapshot
units = nominal ratio * F_receiver / F_target. Never apply a second split.
Event dates are not disclosure timestamps. This module is for ex-post data QA.
"""
from datetime import date
from decimal import Decimal, InvalidOperation
import re
from action_dispositions import classify, IDENTITY, BUYER_RELATION, UNIT_EVIDENCE


def iso_day(value):
    if not isinstance(value, str) or not re.fullmatch(r'[0-9]{4}-[0-9]{2}-[0-9]{2}', value):
        raise ValueError('canonical ISO date required')
    return date.fromisoformat(value)


def native_id(value):
    if not isinstance(value, str) or not re.fullmatch(r'SHARADAR:[1-9][0-9]*', value):
        raise ValueError('native class ID required')
    return value


def amount(value, positive=False):
    if isinstance(value, bool):
        raise ValueError('boolean is not a numeric amount')
    text = str(value)
    if not re.fullmatch(r'[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?', text):
        raise ValueError('ASCII decimal or scientific number required; no whitespace/underscores')
    try:
        number = Decimal(text)
    except (InvalidOperation, ValueError):
        raise ValueError('numeric amount required') from None
    if not number.is_finite() or number < 0 or (positive and number == 0):
        raise ValueError('finite nonnegative amount / positive basis required')
    return number


def cash_to_snapshot(value, target_factor, currency='USD'):
    if currency != 'USD':
        raise ValueError('FX evidence required; currency is not silently converted')
    return amount(value) / amount(target_factor, positive=True)


def stock_to_snapshot(ratio, target_factor, receiver_factor):
    return amount(ratio) * amount(receiver_factor, positive=True) / amount(target_factor, positive=True)


def assess_window(security_id, entry_date, exit_date, rows, dictionary, exceptions=()):
    """Conservative inclusive action guard, not a return/wealth acceptance.

    Rows on entry are included to flag unknown intraday entitlement; dividend
    entitlement arithmetic is separately (entry, exit]. No forward date fills.
    A recognized source type does not establish event-level complete rights.
    """
    native_id(security_id)
    start, end = iso_day(entry_date), iso_day(exit_date)
    if end <= start:
        raise ValueError('fixed horizon must end strictly after entry')
    blockers, metadata, dividends, basis = [], [], [], []
    for exc in exceptions:
        native_id(exc['security_id'])
        event = iso_day(exc['event_date'])
        if exc['security_id'] == security_id and start <= event <= end:
            blockers.append('KNOWN_UNRESOLVED_RIGHT')
    for row in rows:
        native_id(row['security_id'])
        event = iso_day(row['date'])
        if row['security_id'] != security_id or not start <= event <= end:
            continue
        action = row['action']
        role = classify(action, row['source_unit_mode'], row['allowed_route'], row['official_unittype'], dictionary)[0]
        if role == 'UNRECOGNIZED_OR_CONTRACT_MISMATCH':
            blockers.append('TYPE_UNIT_CONTRACT_MISMATCH:' + action)
        elif action in IDENTITY | BUYER_RELATION:
            metadata.append(action)
        elif action in UNIT_EVIDENCE:
            basis.append(action)
        elif action == 'dividend':
            try:
                amount(row['value'])
                if event == start:
                    blockers.append('ENTRY_DAY_DIVIDEND_ENTITLEMENT_UNRESOLVED')
                else:
                    dividends.append(str(amount(row['value'])))
            except ValueError:
                blockers.append('INVALID_DIVIDEND')
        else:
            blockers.append('RIGHTS_OR_CONTINUITY_REQUIRED:' + action)
    return {'status': 'WAIT_SCOPE' if blockers else 'PASS_TYPED_ACTION_DATA_ONLY',
            'blocking_reasons': sorted(set(blockers)), 'metadata_actions': metadata,
            'basis_evidence_actions': basis, 'snapshot_dividends': dividends,
            'holding_window_cleared': False,
            'remaining_requirements': ['exact endpoint prices and basis', 'full rights and horizon valuation',
                                       'zero volume flags are not execution evidence', 'row-set completeness must be established by caller']}


def fixed_cash_wealth(entry_price, entry_date, exit_date, event_date, cash_snapshot,
                      dividends=(), *, complete_cash_only, unresolved_right):
    """Conditional local arithmetic for a fully evidenced cash-only entitlement.

    Cash held uninvested through the original exit. No settlement/interest model.
    Entry and cash must share the same frozen split-only snapshot basis. F is
    anchored to the pre-event target and corresponding receiver quotes of that
    snapshot, not a later mixed vintage. Caller establishes complete cash-only
    rights outside this arithmetic and binds the evidence. Exact zero is allowed
    only as an evidenced zero entitlement, never a substitute for missing rights.
    """
    start, end, event = map(iso_day, (entry_date, exit_date, event_date))
    if not start < event <= end or end <= start:
        raise ValueError('not an eligible holder window; horizon cannot shorten')
    if complete_cash_only is not True or unresolved_right is not False:
        raise ValueError('complete rights evidence required; unknown rights are not zero')
    wealth = amount(cash_snapshot)
    for day, value in dividends:
        day = iso_day(day)
        if not start < day < event:
            raise ValueError('dividend outside pre-termination window or same-day double-counting unresolved')
        wealth += amount(value)
    return {'wealth': str(wealth), 'return': str(wealth / amount(entry_price, positive=True) - 1),
            'exit_date': exit_date, 'cash_policy': 'uninvested through fixed horizon',
            'scope': 'conditional arithmetic only; not settlement or strategy result'}


def verified_cash_case(security_id, entry_date, exit_date, entry_quote, evidence,
                       dividends, *, source_binding, target_quote, action_rows, dictionary, exceptions):
    """Restricted real-case QA entry. Bare caller booleans never establish rights.

    Evidence is a bound, reviewed component record; source_binding is produced by
    the local IO adapter after checking the actual primary file hash. This is not
    a general all-events wealth builder. Complete action rows must cover the full
    fixed window, including adjacent rights and known exceptions.
    """
    native_id(security_id)
    if not isinstance(evidence, dict) or evidence.get('security_id') != security_id:
        raise ValueError('matching bound security evidence required')
    event = evidence['economic_event_date']
    iso_day(event)
    components = evidence['right_components']
    if components != {'cash_USD': evidence['nominal_cash_USD_per_event_target_share'], 'type': 'cash_right'}:
        raise ValueError('complete cash-only component evidence required; no omitted CVR')
    if evidence['unit_check_status'] != 'PASS_SAME_SOURCE_QUOTE_FACTOR_STANDARD_SPLIT_PRODUCT_AND_NOMINAL_COMPONENT_MAPPING_ONLY':
        raise ValueError('reviewed unit evidence required')
    primary = evidence['source_primary']
    if (source_binding.get('sha256') != primary['source_sha256'] or
        source_binding.get('path') != primary['source_path'] or
        not re.fullmatch(r'[a-f0-9]{64}', source_binding.get('sha256',''))):
        raise ValueError('actual primary source binding required')
    if entry_quote['security_id'] != security_id or entry_quote['date'] != entry_date:
        raise ValueError('exact native entry quote required')
    if entry_quote['snapshot_id'] != source_binding['snapshot_id']:
        raise ValueError('entry and entitlement snapshot mismatch')
    if entry_quote['price_basis'] != 'single_snapshot_split_adjusted_share_units':
        raise ValueError('entry price basis mismatch')
    from component_units import basis_at
    if target_quote['date'] != evidence['target_quote_date']:
        raise ValueError('actual target anchor date not bound to reviewed record')
    if not entry_date <= target_quote['date'] < event:
        raise ValueError('target anchor must be pre-completion and within holder window')
    if (amount(target_quote['close'])!=amount(evidence['target_close']) or
        amount(target_quote['closeunadj'])!=amount(evidence['target_closeunadj'])):
        raise ValueError('actual source target anchor differs from reviewed quote')
    factor=basis_at(security_id,event,target_quote,action_rows,source_binding['snapshot_id'])
    if abs(factor-amount(evidence['target_future_split_factor'],positive=True)) > Decimal('0.00000001'):
        raise ValueError('pre-event target factor mismatch')
    cash=cash_to_snapshot(components['cash_USD'],factor)
    if abs(cash-amount(evidence['cash_USD_per_snapshot_target_unit'])) > Decimal('0.00000001'):
        raise ValueError('normalized cash mismatch')
    guard=assess_window(security_id,entry_date,exit_date,action_rows,dictionary,exceptions)
    permitted={'RIGHTS_OR_CONTINUITY_REQUIRED:acquisitionby',
               'RIGHTS_OR_CONTINUITY_REQUIRED:acquisitioncash',
               'RIGHTS_OR_CONTINUITY_REQUIRED:acquisitioncashusd',
               'RIGHTS_OR_CONTINUITY_REQUIRED:delisted'}
    if set(guard['blocking_reasons']) - permitted:
        raise ValueError('other unresolved action/exception cannot be overwritten by cash evidence')
    distribution=[]
    for row in action_rows:
        if row['security_id'] != security_id or not entry_date <= row['date'] <= exit_date:
            continue
        if row['action'] in ('acquisitioncash','acquisitioncashusd'):
            # Provider warehouse/last-trade date and primary completion may differ.
            # Scope requires exactly one typed component and no later distribution.
            if not entry_date < row['date'] <= event:
                raise ValueError('unbound distribution date')
            if amount(row['value']) != amount(components['cash_USD']):
                raise ValueError('typed component does not match primary evidence')
            distribution.append(row)
    if len(distribution)>1:
        raise ValueError('multiple cash components require event-route review')
    terminals=[r for r in action_rows if r['security_id']==security_id and
               entry_date<=r['date']<=exit_date and r['action'] in ('acquisitionby','delisted')]
    terminal_link=source_binding['native_terminal']
    warehouse_day=terminal_link['date']
    if (terminal_link['security_id']!=security_id or terminal_link['action']!='acquisitionby' or
        terminal_link['economic_event_date']!=event or
        terminal_link['link_status']!='PRIMARY_AND_NATIVE_RELATION_MATCHED' or
        not any(r.get('source_record_ordinal')==terminal_link['source_record_ordinal'] and
                r['security_id']==security_id and r['action']=='acquisitionby' and
                r['date']==warehouse_day for r in action_rows)):
        raise ValueError('independent native last-trade/completion link required')
    if not target_quote['date']<=warehouse_day<event:
        raise ValueError('inconsistent target anchor/last-trade/completion order')
    if (sum(r['action']=='acquisitionby' for r in terminals)!=1 or
        sum(r['action']=='delisted' for r in terminals)>1 or
        any(r['date']!=warehouse_day for r in terminals)):
        raise ValueError('terminal metadata must match one bound last-trade event')
    if any(r['date'] not in (warehouse_day,event) for r in distribution):
        raise ValueError('cash component not bound to last-trade/completion event')
    from collections import Counter
    source_dividends=[]
    for r in action_rows:
        if r['security_id']==security_id and entry_date<r['date']<=exit_date and r['action']=='dividend':
            if r['date']>warehouse_day:
                raise ValueError('post-last-trade dividend needs explicit entitlement review')
            source_dividends.append((r['date'],amount(r['value'])))
    if Counter(source_dividends)!=Counter((day,amount(value)) for day,value in dividends):
        raise ValueError('dividends must reconcile exactly to complete source event rows')
    result=fixed_cash_wealth(entry_quote['open'],entry_date,exit_date,event,cash,dividends,
                             complete_cash_only=True,unresolved_right=False)
    result['component_origin']='primary entitlement plus matching native target relationship'
    result['typed_cash_component_rows']=len(distribution)
    result['source_binding']=dict(source_binding)
    result['security_id']=security_id
    result['economic_event_date']=event
    result['scope']='verified local data QA case; not all-events label release'
    return result
