"""Two fixed-author QA oracles on artificial/explicit inputs; no data reader/production engine."""
from datetime import date
from decimal import Decimal,InvalidOperation,localcontext
from fractions import Fraction

OSAP_ID='OSAP:2026.10:AssetGrowth'
JKP_ID='JKP153:at_gr1'

def number(x):
    if x is None or x=='':return None
    d=Decimal(str(x))
    if not d.is_finite():raise ValueError('NONFINITE_AUTHOR_EDGE_NOT_CERTIFIED')
    return Fraction(d)

def osap_growth(current,lag12):
    a,b=number(current),number(lag12)
    if b is None:return None,'missing_lag12'
    if b==0:return None,'zero_lag12'
    if a is None:return None,'missing_current'
    return (a-b)/b,'value'

def jkp_growth(current_at_x,lag12_at_x,count):
    if type(count)is not int or count<1:raise ValueError('count is positive complete-month-grid ordinal')
    a,b=number(current_at_x),number(lag12_at_x)
    if count<=12:return None,'count_not_above12'
    if b is None:return None,'missing_lag12'
    if b<=0:return None,'nonpositive_lag12'
    if a is None:return None,'missing_current'
    return a/b-1,'value'

def month_index(s):
    d=date.fromisoformat(s);return d.year*12+d.month-1

def monthly_pair(rows,source_id,current_month,*,entity,currency,count=None):
    """Exact calendar-key lookup. Caller supplies AUTHOR-stage assets, not arbitrary two reports."""
    current=month_index(current_month);selected={}
    for r in rows:
        if r['entity']!=entity or r['currency']!=currency:raise ValueError('cross_entity_or_currency_not_joinable')
        m=month_index(r['month'])
        if m in selected:raise ValueError('duplicate_month_requires_explicit_vintage_resolution')
        selected[m]=r['value']
    if current not in selected:return None,'absent_current_month'
    lag=selected.get(current-12)
    if source_id==OSAP_ID:return osap_growth(selected[current],lag)
    if source_id==JKP_ID:return jkp_growth(selected[current],lag,count)
    raise ValueError('explicit_fixed_source_id_required')

def jkp_assets_helper(*,at=None,seq=None,ceq=None,pstk_x=None,lt=None,dltt=None,lct=None,lo=None,txditc=None):
    """Frozen ordered at_x branch ONLY; caller supplies standardized same-unit same-entity leaves.
    Original negative raw at is NULLed before coalesce. Ordered fallback is not a general latest-good rule.
    """
    a=number(at)
    if a is not None and a<0:a=None
    if a is not None:return a,'at_direct'
    sx=number(seq)
    if sx is None:
        ce=number(ceq)
        if ce is not None:sx=ce+(number(pstk_x)or Fraction(0))
        elif a is not None and number(lt)is not None:sx=a-number(lt)
    debt=number(dltt)
    if sx is None or debt is None:return None,'missing_required_fallback_leaf'
    return sx+debt+sum((number(x)or Fraction(0)for x in (lct,lo,txditc)),Fraction(0)),'seq_x_plus_dltt_plus_optional'

def combine_jkp(annual,quarterly):
    """Per-characteristic merge at ONE supplied public_date, after independent branch calculations."""
    if annual is None:return (quarterly or {}).get('value'),'quarterly_only_or_bothmissing'
    if quarterly is None:return annual['value'],'annual_only'
    if annual['value'] is None:return quarterly['value'],'annual_NULL_take_quarterly'
    if quarterly['value'] is not None and date.fromisoformat(quarterly['datadate'])>date.fromisoformat(annual['datadate']):
        return quarterly['value'],'fresher_quarterly'
    return annual['value'],'annual_equal_or_fresher_or_quarterly_NULL'

def decimal_text(value):
    if value is None:return None
    with localcontext()as c:
        c.prec=60
        return str(Decimal(value.numerator)/Decimal(value.denominator))
