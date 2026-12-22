"""Bounded canceled-common-claim input; no missing-price zero imputation."""
from datetime import date
import re


def day(value):
    if not isinstance(value,str) or not re.fullmatch('[0-9]{4}-[0-9]{2}-[0-9]{2}',value):raise ValueError('canonical ISO date required')
    return date.fromisoformat(value)


def assess(plan,proof,*,entry_quote_valid,other_rights_unresolved,retained_cash_components):
    native=plan['security_id']
    if native!=proof['security_id']:return {'status':'NOT_THIS_NATIVE_COMMON_CLASS','verified_zero_right_input':False}
    entry=day(plan['expected_entry_at'][:10]);exit=day(plan['expected_exit_at'][:10]);effective=day(proof['effective_date'])
    if exit<=entry:raise ValueError('fixed exit must follow entry')
    if not proof['primary_common_and_related_equity_cancellation_verified']:
        return {'status':'WAIT_PRIMARY_RIGHTS_SCOPE','verified_zero_right_input':False}
    if entry>=effective:
        return {'status':'WAIT_ENTRY_ON_OR_AFTER_CANCELLATION','verified_zero_right_input':False}
    # Primary source has a date, not an intraday effective instant. Only an exit
    # on a strictly later calendar date is unambiguously after cancellation.
    if exit<=effective:
        return {'status':'NOT_EFFECTIVE_UNAMBIGUOUSLY_BY_ORIGINAL_EXIT','verified_zero_right_input':False}
    if other_rights_unresolved or retained_cash_components:
        return {'status':'VERIFIED_ZERO_COMMON_COMPONENT_OTHER_RIGHTS_SEPARATE','verified_zero_right_input':False,
                'verified_common_claim_value':0.0}
    if not entry_quote_valid:
        return {'status':'VERIFIED_ZERO_COMMON_COMPONENT_ENTRY_QUOTE_MISSING','verified_zero_right_input':False,
                'verified_common_claim_value':0.0}
    return {'status':'verified_zero_right_input','verified_zero_right_input':True,
        'verified_common_claim_value':0.0,'economic_terminal_value':0.0,
        'value_source':'actual primary common-equity and related-right cancellation, no consideration',
        'valuation_date':plan['expected_exit_at'][:10],'original_valuation_at':plan['expected_exit_at'],
        'effective_cancellation_date':proof['effective_date'],'missing_market_quote_filled':False,
        'cash_distribution_recorded':False,'no_formal_return_label':True}
