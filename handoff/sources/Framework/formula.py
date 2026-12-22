"""Unit-aware arithmetic shared by reconciliation and screening. Never ranks."""
from decimal import Decimal,localcontext

# numerator, denominator, offset, direction, input unit
RULES={
 'momentum_12_1': ('month_1','month_12',1,1,'USD_adj'),
 'gross_profit_assets': ('gross_profit','assets',0,1,'USD'),
 'roc10_trend': ('close','close_10',1,1,'USD_adj'),
 'roc10_reversal': ('close','close_10',1,-1,'USD_adj')}
BASIS={'momentum_12_1':'closeadj','gross_profit_assets':'annual_usd','roc10_trend':'close','roc10_reversal':'close'}
def evaluate(rule,fields,unit,basis):
    a,b,offset,direction,expected=RULES[rule]
    if type(fields)!=dict or set(fields)!={a,b} or unit!=expected or basis!=BASIS[rule]:
        raise ValueError('公式输入字段、单位或价格口径冲突')
    x,y=(Decimal(str(fields[k])) for k in (a,b))
    if not x.is_finite() or not y.is_finite() or y<=0 or (offset and x<=0):
        raise ValueError('分母或输入数值不合格')
    with localcontext() as context:
        context.prec=34
        return x/y-offset

def config(rule,limit=20):
    if type(limit)!=int or not 1<=limit<=20:
        raise ValueError('样例展示名额须为 1 至 20 的整数')
    return dict(rule=rule,definition=RULES[rule],basis=BASIS[rule],top_k=limit,
                tie='average_rank_then_permanent_id',shortage='no_fill',unit='ratio',precision=34)
