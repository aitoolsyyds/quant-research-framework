"""Contracted components only. Converted units are never complete terminal wealth.

Price anchors must be from the same fixed snapshot, on/before the warehouse
terms date. A prior boundary anchor is usable only with no intervening typed
split/ADR-ratio change. This uses the provider's action-completeness assumption.
No future price, FX fill, ticker-based receiving-class guess or payout inference.
"""
from action_adapter import amount,iso_day,native_id,cash_to_snapshot,stock_to_snapshot
from action_dispositions import classify


def basis_at(security_id,event_date,quote,actions,snapshot_id):
    native_id(security_id);event=iso_day(event_date)
    if quote is None:
        raise ValueError('MISSING_UNIT_BASIS_QUOTE')
    if quote['security_id']!=security_id or quote['snapshot_id']!=snapshot_id:
        raise ValueError('CLASS_OR_SNAPSHOT_MISMATCH')
    anchor=iso_day(quote['date'])
    if anchor>event:
        raise ValueError('FUTURE_UNIT_BASIS_FORBIDDEN')
    for row in actions:
        if row['action'] in ('split','adrratiosplit') and anchor<iso_day(row['date'])<=event:
            raise ValueError('INTERVENING_SHARE_BASIS_CHANGE_NEEDS_EXACT_EVENT_QUOTE')
    return amount(quote['closeunadj'],positive=True)/amount(quote['close'],positive=True)


def convert_component(row,dictionary,target_quote,receiver_quote,target_actions,receiver_actions,*,snapshot_id):
    """Return value of a typed contractual component, never a full payout.

    Only legacy USD/share cash and nominal receiving-share ratio are supported.
    Elections, foreign currency, estimated/best-effort and listing-unit actions
    require further typed adapters, rather than automatic value summation.
    """
    native_id(row['security_id']);iso_day(row['date'])
    if classify(row['action'],row['source_unit_mode'],row['allowed_route'],row['official_unittype'],dictionary)[0]=='UNRECOGNIZED_OR_CONTRACT_MISMATCH':
        raise ValueError('TYPE_UNIT_CONTRACT_MISMATCH')
    if row['action'] not in ('acquisitioncash','acquisitionstock','spinoff'):
        raise ValueError('COMPONENT_TERMS_OR_FX_REVIEW_REQUIRED')
    try:
        target=basis_at(row['security_id'],row['date'],target_quote,target_actions,snapshot_id)
    except ValueError as e:
        raise ValueError('TARGET_'+str(e)) from e
    output={'security_id':row['security_id'],'date':row['date'],'action':row['action'],
        'source_value':row['value'],'source_unit_mode':row['source_unit_mode'],
        'target_factor':str(target),'target_anchor_date':target_quote['date'],
        'snapshot_id':snapshot_id,'full_wealth_status':'WAIT_COMPLETE_RIGHTS_AND_FIXED_HORIZON',
        'basis_assumption':'same-source snapshot; action-complete interval; no intervening share-basis event'}
    if row['action']=='acquisitioncash':
        if row['official_unittype']!='USD/share':raise ValueError('UNSUPPORTED_CASH_LISTING_UNIT')
        output.update(component_value=str(cash_to_snapshot(row['value'],target)),
                      component_unit='USD_PER_SNAPSHOT_TARGET_SHARE',component_kind='cash_entitlement')
    else:
        if row['official_unittype']!='ratio':raise ValueError('UNSUPPORTED_RECEIVING_UNIT')
        receiver=row.get('receiver_security_id')
        if receiver is None:raise ValueError('MISSING_RECEIVING_NATIVE_CLASS')
        native_id(receiver)
        source_receiver=row.get('contra_permaticker')
        native=amount(source_receiver,positive=True)
        if native!=native.to_integral_value() or receiver!='SHARADAR:'+str(int(native)):
            raise ValueError('RECEIVING_NATIVE_CLASS_NOT_BOUND_TO_SOURCE_CONTRA')
        if receiver==row['security_id']:
            raise ValueError('RECEIVER_EQUALS_TARGET_NEEDS_UNIT_CONTINUITY_REVIEW')
        try:
            factor=basis_at(receiver,row['date'],receiver_quote,receiver_actions,snapshot_id)
        except ValueError as e:
            raise ValueError('RECEIVER_'+str(e)) from e
        output.update(receiver_security_id=receiver,receiver_factor=str(factor),receiver_anchor_date=receiver_quote['date'],
            component_value=str(stock_to_snapshot(row['value'],target,factor)),
            component_unit='SNAPSHOT_RECEIVER_SHARES_PER_SNAPSHOT_TARGET_SHARE',component_kind=('distributed_stock_entitlement' if row['action']=='spinoff' else 'stock_entitlement'))
    return output
