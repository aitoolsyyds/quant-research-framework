"""Purpose-aware direct balance leaves on exact fiscal-report month keys."""
from operators import InputIssue
class PurposeContext:
    def __init__(self,records,target):self.records=records;self.target=target;self.used=[];self.branches=[]
    def read(self,field,lag=0):
        month=self.target-lag
        if month not in self.records:raise InputIssue('CACHE_EXACT_REPORT_MONTH_ABSENT_'+str(lag))
        row=self.records[month]
        if field not in row:raise InputIssue('UNBOUND_FIELD_'+field)
        cell=row[field];self.used.extend(dict(r,requested_field=field,requested_calendar_lag=lag)for r in cell['refs'])
        if cell['state']!='VALID':
            if cell['state']=='SOURCE_MISSING'and field in('assets','assetsc','liabilitiesc'):
                raise InputIssue('HELD_UNBOUND_HELPER_FALLBACK_'+field)
            raise InputIssue(cell['state']+':'+field)
        value=cell['value']
        if field=='assets'and value<0:raise InputIssue('HELD_UNBOUND_NEGATIVE_AT_X_FALLBACK')
        if field=='cashneq'and value<0:raise InputIssue('SOURCE_PREPARER_NEGATIVE_CASH_NULL')
        self.branches.append('DIRECT_NATIVE_FIELD_'+field)
        return value

def merge(annual,quarterly):
    if annual['value']is None:return quarterly,'ANNUAL_NULL_TAKE_QUARTERLY'
    if quarterly['value']is not None and quarterly['reportperiod']>annual['reportperiod']:return quarterly,'FRESHER_NON_NULL_QUARTERLY'
    return annual,'ANNUAL_EQUAL_FRESHER_OR_QUARTERLY_NULL'
