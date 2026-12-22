"""Shared annual finite-branch arithmetic; no data reader or general framework."""
from fractions import Fraction

class InputState(Exception):
    def __init__(self, code):
        self.code = code
        super().__init__(code)

def ratio(a, b, explicit_zero_null=False):
    if b == 0:
        raise InputState('SOURCE_EXPLICIT_ZERO_NULL' if explicit_zero_null else 'HELD_UNBOUND_SOURCE_ZERO_DIVISION')
    return a / b

def calculate(name, context):
    v = context.value
    if name == 'GPlag':
        return ratio(v('revenue') - v('cor'), v('assets', 12))
    if name == 'OPLeverage':
        return ratio(v('cor') + v('sgna', null_zero=True), v('assets'))
    if name == 'OperProfRDLagAT':
        return ratio(v('revenue') - v('cor') - v('sgna') + v('rnd', null_zero=True), v('assets', 12), True)
    if name == 'CapTurnover':
        return ratio(v('revenue', 12), v('assets', 24))
    if name in ('salecash', 'saleinv', 'salerec'):
        field = {'salecash': 'cashneq', 'saleinv': 'inventory', 'salerec': 'receivables'}[name]
        return ratio(v('revenue'), v(field))
    if name == 'sgr':
        return ratio(v('revenue'), v('revenue', 12), True) - 1
    if name == 'quick':
        return ratio(v('assetsc') - v('inventory'), v('liabilitiesc'))
    if name in ('ChInv', 'DelCOA', 'DelLTI', 'DelSTI'):
        average = (v('assets') + v('assets', 12)) / 2
        if name == 'ChInv':
            delta = v('inventory') - v('inventory', 12)
        elif name == 'DelCOA':
            delta = (v('assetsc') - v('cashneq')) - (v('assetsc', 12) - v('cashneq', 12))
        else:
            field = 'investmentsnc' if name == 'DelLTI' else 'investmentsc'
            delta = v(field) - v(field, 12)
        return ratio(delta, average)
    if name == 'rd_sale':
        result = ratio(v('rnd', 12), v('revenue', 12))
        if result == 0:
            raise InputState('SOURCE_POSTFILTER_ZERO_NULL')
        return result
    if name == 'SurpriseRD':
        # Source only emits 0/1 when current and lagged R&D are both known.
        rd, oldrd = v('rnd'), v('rnd', 12)
        try:
            sale, assets, oldassets = v('revenue'), v('assets'), v('assets', 12)
        except InputState as exc:
            if exc.code.startswith('SOURCE_MISSING'):
                return Fraction(0)  # Original NaN comparisons false, known R&D base.
            raise
        conditions = [ratio(rd, sale) > 0, ratio(rd, assets) > 0,
                      ratio(rd, oldrd) > Fraction(21, 20),
                      ratio(ratio(rd, assets), ratio(oldrd, oldassets)) > Fraction(21, 20)]
        return Fraction(int(all(conditions)))
    raise ValueError('UNREGISTERED_SOURCE_FORMULA')
