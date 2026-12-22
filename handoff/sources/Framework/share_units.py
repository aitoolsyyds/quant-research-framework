"""Exact text, separate raw and split-adjusted share quantities, no unit conversion."""
import re
from decimal import Decimal,Context,localcontext
ADJUSTED='split_adjusted_shares'
RAW='unadjusted_shares'

def shares(text,unit):
    if text is None or text=='':raise ValueError('成交股数缺失')
    if unit not in (RAW,ADJUSTED):raise ValueError('股数口径待核')
    if type(text) is not str or len(text)>96 or not re.fullmatch(r'-?[0-9]+(?:\.[0-9]+)?(?:[Ee][+-]?[0-9]{1,2})?',text):
        raise ValueError('股数须为原始十进制文本')
    value=Decimal(text)
    if abs(value.as_tuple().exponent)>96 or abs(value.adjusted())>96:raise ValueError('成交股数精度或指数越界')
    if Decimal(format(value,'f'))!=value:raise ValueError('股数还原失败')
    if value.is_signed():raise ValueError('成交股数为负')
    if unit==RAW and value!=value.to_integral_value():raise ValueError('未调整股数非整数')
    return value

def median20(items,unit):
    values=sorted(shares(v,unit) for v in items)
    if len(values)!=20:raise ValueError('股数窗口不足或重复')
    width=max(v.adjusted() for v in values)-min(v.as_tuple().exponent for v in values)
    with localcontext(Context(prec=max(34,width+4))):
        return (values[9]+values[10])/2,values.count(0)
