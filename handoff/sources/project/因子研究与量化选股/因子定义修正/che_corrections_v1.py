"""Explicit native broad-cash versions; not a claim of Compustat equivalence.

Context.value(field, lag=0) must return exact selected values, or None ONLY for
known source nulls, and reject unknown quality/future inputs. Annual calendar
selection and unit/vintage checks remain the caller's data-contract duties.
"""
from fractions import Fraction
from decimal import Decimal
from math import isfinite, isnan

VERSION = 'SHARADAR_BROAD_CASH_MAPPING_RESEARCH_V1'
SUPPORTED = {'OSAP:2026.10:' + name for name in ('salecash', 'DelCOA', 'currat', 'pchcurrat')}


def exact(value):
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, Fraction, Decimal)):
        raise ValueError('EXACT_SELECTED_VALUE_REQUIRED')
    return Fraction(value)


def broad_cash(context, lag=0):
    cash = exact(context.value('cashneq', lag))
    investments = exact(context.value('investmentsc', lag))
    # Unknown/missing short-term investments may never silently mean zero.
    if cash is None or investments is None:
        raise ValueError('MISSING_BROAD_CASH_COMPONENT')
    return cash + investments


def divide(a, b):
    if a is None or b is None:
        return None
    if b == 0:
        return float('nan') if a == 0 else float('inf')
    return a / b


def current_ratio(context, lag=0):
    assets = exact(context.value('assetsc', lag))
    if assets is None:
        cash = broad_cash(context, lag)
        receivables = exact(context.value('receivables', lag))
        inventory = exact(context.value('inventory', lag))
        assets = None if receivables is None or inventory is None else cash + receivables + inventory
    liabilities = exact(context.value('liabilitiesc', lag))
    if liabilities is None:
        liabilities = exact(context.value('payables', lag))
    value = divide(assets, liabilities)
    return None if isinstance(value, float) and isnan(value) else value


def calculate(source_id, context):
    if source_id not in SUPPORTED:
        raise ValueError('UNREGISTERED_CORRECTION')
    name = source_id.rsplit(':', 1)[1]
    if name == 'salecash':
        denominator = broad_cash(context)
        if denominator == 0:
            raise ValueError('HELD_UNBOUND_SOURCE_ZERO_DIVISION')
        value = divide(exact(context.value('revenue')), denominator)
    elif name == 'DelCOA':
        current = exact(context.value('assetsc')) - broad_cash(context)
        previous = exact(context.value('assetsc', 12)) - broad_cash(context, 12)
        average = (exact(context.value('assets')) + exact(context.value('assets', 12))) / 2
        if average == 0:
            raise ValueError('HELD_UNBOUND_SOURCE_ZERO_DIVISION')
        value = divide(current - previous, average)
    elif name == 'currat':
        value = current_ratio(context)
    else:
        current, previous = current_ratio(context), current_ratio(context, 12)
        value = None if current is None or previous is None else divide(current - previous, previous)
        # Author's pchcurrat explicitly maps computed null to zero; not a cash fill.
        if value is None:
            return Fraction(0)
    if value is None:
        raise ValueError('SOURCE_DEFINED_NULL')
    if not isfinite(value):
        raise ValueError('HELD_SOURCE_NONFINITE')
    return value

JKP_CASH_AFFECTED = {
    'JKP153:cash_at', 'JKP153:coa_gr1a', 'JKP153:aliq_at',
    'JKP-EXT251:cash_cl', 'JKP-EXT251:cash_lt',
    'JKP-EXT251:cash_gr1a', 'JKP-EXT251:cash_gr3a',
    'JKP-EXT251:coa_gr3a', 'JKP-EXT251:oa_gr1a',
    'JKP-EXT251:oa_gr3a', 'JKP-EXT251:caliq_cl',
}


class BroadCashReadContext:
    """Replace the CHE-bound read, retaining the original operator and guards.

    The wrapped purpose-aware context owns fiscal selection, units, quality,
    clock checks, and all helpers. Both raw components are tracked by read().
    Only use for the enumerated cash-affected JKP IDs, not all cashneq uses.
    """
    def __init__(self, context):
        self.context = context

    def __getattr__(self, name):
        return getattr(self.context, name)

    def read(self, field, lag=0, role='raw'):
        if field != 'cashneq':
            return self.context.read(field, lag, role=role)
        cash = exact(self.context.read('cashneq', lag, role=role))
        investments = exact(self.context.read('investmentsc', lag, role='raw'))
        if cash is None or investments is None:
            raise ValueError('MISSING_BROAD_CASH_COMPONENT')
        return cash + investments


def calculate_jkp(source_id, context, count, original_calculate):
    if source_id not in JKP_CASH_AFFECTED:
        raise ValueError('UNREGISTERED_CASH_MAPPING_OVERRIDE')
    # Reuse the exact selected original operator; preserve its mode, lag and null rules.
    return original_calculate(source_id.split(':', 1)[1], BroadCashReadContext(context), count)
