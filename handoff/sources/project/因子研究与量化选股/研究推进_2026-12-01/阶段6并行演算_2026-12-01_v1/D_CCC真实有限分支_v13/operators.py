"""Literal JKP efficiency calls: no silent common-denominator substitution."""
from fractions import Fraction
from flow_context import InputIssue,BalanceContext
from operators_v5_1 import safe_div

def mean_year(ctx,field,role='raw'):
    vals=[]
    for lag in (0,12):
        try:vals.append(ctx.read(field,lag,role=role))
        except InputIssue as e:
            if not e.code.startswith('SOURCE_MISSING_RAW_ROLE'):raise
            vals.append(None)
    if vals[0]is None and vals[1]is None:raise InputIssue('SOURCE_MEAN_YEAR_BOTH_NULL')
    ctx.branches.append('MEAN_YEAR_BOTH_AVERAGE'if all(v is not None for v in vals)else'MEAN_YEAR_TRUE_SOURCE_NULL_USE_OTHER')
    return sum(v for v in vals if v is not None)/sum(v is not None for v in vals)

def days(ctx,stock,flow):return safe_div(365*mean_year(ctx,stock),ctx.read(flow),1)

def calculate(name,ctx,count):
    if name=='saleq_gr1'and ctx.dimension=='ARY':raise InputIssue('SOURCE_ANNUAL_SALE_QTR_EXPLICIT_NULL')
    if count<=12:raise InputIssue('CACHE_CALENDAR_HISTORY_NOT_ABOVE_12')
    if name=='saleq_gr1':
        # sale_qtr saved before negative annual/TTM sale_x cleaning in source4552.
        current=BalanceContext.read(ctx,'revenue');old=BalanceContext.read(ctx,'revenue',12)
        if old<=0:raise InputIssue('SOURCE_LAG_QUARTER_SALE_NOT_POSITIVE')
        return current/old-1
    if name=='at_turnover':return safe_div(ctx.read('revenue'),mean_year(ctx,'assets','at_x'),1)
    if name=='inv_turnover':return safe_div(ctx.read('cor'),mean_year(ctx,'inventory'),1)
    if name=='rec_turnover':return safe_div(ctx.read('revenue'),mean_year(ctx,'receivables'),1)
    if name=='ap_turnover':
        numerator=ctx.read('cor')+ctx.read('inventory')-ctx.read('inventory',12)
        return safe_div(numerator,mean_year(ctx,'payables'),1)
    if name=='inv_days':return days(ctx,'inventory','cor')
    if name=='rec_days':return days(ctx,'receivables','revenue')
    if name=='ap_days':return days(ctx,'payables','cor')
    if name=='cash_conversion':
        value=days(ctx,'inventory','cor')+days(ctx,'receivables','revenue')-days(ctx,'payables','cor')
        if value<0:raise InputIssue('SOURCE_CASH_CONVERSION_NEGATIVE_FILTER_NULL')
        return value
    raise ValueError('unregistered source '+name)
