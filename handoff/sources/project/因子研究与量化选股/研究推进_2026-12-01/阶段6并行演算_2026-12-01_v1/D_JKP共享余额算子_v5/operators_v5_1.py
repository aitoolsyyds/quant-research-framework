"""JKP declared direct-balance project branch only, not full helper preparation."""
from fractions import Fraction

class InputIssue(Exception):
    def __init__(self,code):self.code=code;super().__init__(code)

RATIOS={
 'inv_act':('inventory','assetsc',1), 'rec_act':('receivables','assetsc',1),
 'lt_ppen':('liabilities','ppnenet',1), 'cash_lt':('cashneq','liabilities',1),
 'cl_lt':('liabilitiesc','liabilities',1),'ca_cl':('assetsc','liabilitiesc',3),
 'cash_cl':('cashneq','liabilitiesc',3),'cash_at':('cashneq','assets',3)}
GROWTH_FIELDS={'inv':'inventory','ca':'assetsc','cl':'liabilitiesc','lt':'liabilities'}
CHANGE_FIELDS={'inv':'inventory','sti':'investmentsc','lti':'investmentsnc','ap':'payables','cash':'cashneq','rec':'receivables','intan':'intangibles'}

def safe_div(numerator,denominator,mode):
    if mode not in(1,3):raise ValueError('only source modes1 and3 in this batch')
    if denominator==0 or(mode==3 and denominator<0):raise InputIssue('SOURCE_SAFE_DIV_DENOMINATOR_NULL_MODE'+str(mode))
    return numerator/denominator

def growth(current,lag,horizon,count):
    if type(count)is not int or count<1:raise ValueError('calendar-grid count must be positive int')
    if count<=horizon:raise InputIssue('CACHE_CALENDAR_HISTORY_NOT_ABOVE_'+str(horizon))
    if lag<=0:raise InputIssue('SOURCE_GROWTH_LAG_NOT_POSITIVE')
    return current/lag-1

def change(current,lag,assets,horizon,count):
    if type(count)is not int or count<1:raise ValueError('calendar-grid count must be positive int')
    if count<=horizon:raise InputIssue('CACHE_CALENDAR_HISTORY_NOT_ABOVE_'+str(horizon))
    if assets<=0:raise InputIssue('SOURCE_CHANGE_CURRENT_ASSETS_NOT_POSITIVE')
    return(current-lag)/assets

def calculate(name,context,count):
    # context.read remains purpose-aware: bad quality never becomes source NULL.
    if name in RATIOS:
        n,d,mode=RATIOS[name]
        nr='ca_x'if name=='ca_cl'else'cl_x'if name=='cl_lt'else'raw'
        dr='at_x'if name=='cash_at'else'cl_x'if name in('ca_cl','cash_cl')else'raw'
        return safe_div(context.read(n,role=nr),context.read(d,role=dr),mode)
    base,suffix=name.split('_gr');horizon=36 if suffix.startswith('3')else 12
    if suffix.endswith('a'):
        field=CHANGE_FIELDS[base]
        # Guard count before requesting a non-existent calendar endpoint.
        if count<=horizon:raise InputIssue('CACHE_CALENDAR_HISTORY_NOT_ABOVE_'+str(horizon))
        return change(context.read(field),context.read(field,horizon),context.read('assets',role='at_x'),horizon,count)
    field=GROWTH_FIELDS[base]
    if count<=horizon:raise InputIssue('CACHE_CALENDAR_HISTORY_NOT_ABOVE_'+str(horizon))
    role={'ca':'ca_x','cl':'cl_x'}.get(base,'raw')
    return growth(context.read(field,role=role),context.read(field,horizon,role=role),horizon,count)
