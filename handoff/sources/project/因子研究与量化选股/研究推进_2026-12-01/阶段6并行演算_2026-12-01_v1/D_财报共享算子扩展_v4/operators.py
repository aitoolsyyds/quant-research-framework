"""Seven registered source variants; exact arithmetic and per-source branches."""
from fractions import Fraction
import sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parent.parent/'D_共享财报公式组_v2'))
from calculator import InputState

def ratio(numerator, denominator, zero_policy='hold', minimum_abs=None):
    if denominator == 0 or (minimum_abs is not None and abs(denominator) <= minimum_abs):
        raise InputState('SOURCE_EXPLICIT_DENOMINATOR_NULL' if zero_policy=='null' else 'HELD_UNBOUND_SOURCE_ZERO_DIVISION')
    return numerator / denominator

def growth(current, baseline, **policy):
    return ratio(current-baseline,baseline,**policy)

def missing_branch(exc):
    return exc.code.startswith(('ABSENT_CALENDAR_MODEL_MONTH_', 'SOURCE_MISSING', 'SOURCE_NOT_AVAILABLE', 'SOURCE_EXPLICIT_DENOMINATOR_NULL'))

def calculate(name, context):
    v=context.value
    if name=='ChNCOA':
        def ncoa(lag):return v('assets',lag)-v('assetsc',lag)-v('investmentsnc',lag,null_zero=True)
        return ratio(ncoa(0)-ncoa(12),v('assets',12))
    if name=='pchsaleinv':
        current=ratio(v('revenue'),v('inventory'),zero_policy='null')
        old=ratio(v('revenue',12),v('inventory',12),zero_policy='null')
        return growth(current,old,zero_policy='null')
    if name=='pchgm_pchsale':
        return growth(v('revenue')-v('cor'),v('revenue',12)-v('cor',12))-growth(v('revenue'),v('revenue',12))
    config={'GrSaleToGrInv':('revenue','inventory','null',None),
            'GrSaleToGrReceivables':('revenue','receivables','hold',None),
            'GrSaleToGrOverhead':('revenue','sgna','null',None),
            'GrGMToGrSales':('gross_margin','revenue','null',Fraction(1,10**12))}
    left,right,zero,epsilon=config[name]
    def value(field,lag=0):return v('revenue',lag)-v('cor',lag) if field=='gross_margin' else v(field,lag)
    def component(field,average):
        baseline=(value(field,12)+value(field,24))/2 if average else value(field,12)
        return growth(value(field),baseline,zero_policy=zero,minimum_abs=epsilon)
    try:return component(left,True)-component(right,True)
    except InputState as exc:
        if not missing_branch(exc):raise
        context.branches.append('SOURCE_PRIMARY_NULL_FALLBACK_12M:'+exc.code)
        return component(left,False)-component(right,False)
