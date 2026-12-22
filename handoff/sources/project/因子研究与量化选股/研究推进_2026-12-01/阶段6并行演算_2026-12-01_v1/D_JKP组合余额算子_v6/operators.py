"""Eleven JKP code-version composite-balance project branches, no full helpers."""
import sys
from pathlib import Path
from fractions import Fraction
sys.path.insert(0,str(Path(__file__).resolve().parent.parent/'D_JKP共享余额算子_v5'))
from operators_v5_1 import InputIssue,safe_div,change

def raw_or_zero(context,field,lag):
    try:return context.read(field,lag)
    except InputIssue as exc:
        if exc.code.startswith('SOURCE_MISSING_RAW_ROLE'):
            context.branches.append('SOURCE_COALESCE_NULL_TO_ZERO_'+field)
            return Fraction(0)
        raise

def component(kind,context,lag=0):
    read=context.read
    if kind=='coa':return read('assetsc',lag,role='ca_x')-read('cashneq',lag)
    if kind=='ncoa':return read('assets',lag,role='at_x')-read('assetsc',lag,role='ca_x')-raw_or_zero(context,'investmentsnc',lag)
    if kind=='fna':return raw_or_zero(context,'investmentsc',lag)+raw_or_zero(context,'investmentsnc',lag)
    if kind=='nwc':return read('assetsc',lag,role='ca_x')-read('liabilitiesc',lag,role='cl_x')
    if kind=='aliq':
        return read('cashneq',lag)+Fraction(3,4)*component('coa',context,lag)+Fraction(1,2)*(read('assets',lag,role='at_x')-read('assetsc',lag,role='ca_x')-raw_or_zero(context,'intangibles',lag))
    if kind=='caliq':
        try:return read('assetsc',lag,role='ca_x')-read('inventory',lag)
        except InputIssue as exc:
            if exc.code.startswith('SOURCE_MISSING_RAW_ROLE'):
                context.branches.append('SOURCE_CALIQ_SECOND_COALESCE_CASH_PLUS_REC')
                return read('cashneq',lag)+read('receivables',lag)
            raise
    raise ValueError('unregistered component '+kind)

def calculate(name,context,count):
    if name=='nwc_at':return safe_div(component('nwc',context),context.read('assets',role='at_x'),1)
    if name=='caliq_cl':return safe_div(component('caliq',context),context.read('liabilitiesc',role='cl_x'),3)
    if name=='aliq_at':
        if count<=12:raise InputIssue('CACHE_CALENDAR_HISTORY_NOT_ABOVE_12')
        return safe_div(component('aliq',context),context.read('assets',12,role='at_x'),3)
    base,suffix=name.split('_gr');horizon=36 if suffix=='3a'else 12
    if count<=horizon:raise InputIssue('CACHE_CALENDAR_HISTORY_NOT_ABOVE_'+str(horizon))
    return change(component(base,context),component(base,context,horizon),context.read('assets',role='at_x'),horizon,count)
