"""Eight fixed code formulas. Raw zero-denominator IEEE branches held explicitly."""
from fractions import Fraction as F
from quarter_panel_v9_1 import Issue

def ratio(a,b,explicit_zero=False,nan_drop=False):
    if a is None or b is None:raise Issue('SOURCE_DEFINED_NULL')
    if b==0:
        if nan_drop and a==0:raise Issue('SOURCE_NAN_DROPPED_BY_PANDAS_EXPORT')
        raise Issue('SOURCE_EXPLICIT_ZERO_NULL'if explicit_zero else'HELD_UNBOUND_SOURCE_NONFINITE_ZERO_DEN')
    return a/b

def calculate(name,ctx):
    # Original left-join variants have stock-calendar rows even without current Q data.
    if name not in('GPlag_q','rd_sale_q')and ctx.target not in ctx.qgrid:raise Issue('MISSING_CURRENT_Q_INNER_JOIN_MODEL_ROW')
    if name=='ChTax'and ctx.target not in ctx.ygrid:raise Issue('MISSING_CURRENT_ANNUAL_INNER_JOIN_MODEL_ROW')
    v=ctx.read
    if name=='GPlag_q':
        den=v('assets',3)
        if den is None or den==0:raise Issue('SOURCE_EXPLICIT_L3_ASSETS_NULL_OR_ZERO')
        return ratio(ctx.difference(v('revenue'),v('cor')),den)
    if name=='OPLeverage_q':return ratio(ctx.sum([v('sgna',null_zero=True),v('cor')]),v('assets'),nan_drop=True)
    if name=='OperProfRDLagAT_q':return ratio(ctx.sum([v('revenue'),ctx.negative(v('cor')),ctx.negative(v('sgna')),v('rnd',null_zero=True)]),v('assets',3))
    if name=='CapTurnover_q':return ratio(v('revenue'),v('assets',3),nan_drop=True)
    if name=='sgr_q':return ratio(v('revenue'),v('revenue',12),True)-1
    if name=='AssetGrowth_q':
        a,b=v('assets'),v('assets',12);return ratio(ctx.difference(a,b),b)
    if name=='rd_sale_q':
        value=ratio(v('rnd',12),v('revenue',12),nan_drop=True)
        if value==0:raise Issue('SOURCE_POSTFILTER_ZERO_NULL')
        return value
    if name=='ChTax':
        ctx.require_row('ARY')
        return ratio(ctx.difference(v('taxexp'),v('taxexp',12)),v('assets',12,dimension='ARY'))
    raise ValueError('exact eight source IDs only')
