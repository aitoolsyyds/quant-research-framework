"""Purpose-aware direct balance leaves on exact fiscal-report month keys."""
from operators_v5_1 import InputIssue
class PurposeContext:
    def __init__(self,records,target):self.records=records;self.target=target;self.used=[];self.branches=[]
    def read(self,field,lag=0,role="raw"):
        helpers={"at_x":"assets","ca_x":"assetsc","cl_x":"liabilitiesc"}
        if role!="raw" and helpers.get(role)!=field:raise InputIssue("REJECTED_ROLE_FIELD_MISMATCH")
        month=self.target-lag
        if month not in self.records:raise InputIssue('CACHE_EXACT_REPORT_MONTH_ABSENT_'+str(lag))
        row=self.records[month]
        if field not in row:raise InputIssue('UNBOUND_FIELD_'+field)
        cell=row[field];self.used.extend(dict(r,requested_field=field,requested_calendar_lag=lag)for r in cell['refs'])
        if cell['state']!='VALID':
            if cell['state']=='SOURCE_MISSING'and role in helpers:
                raise InputIssue('HELD_UNBOUND_HELPER_FALLBACK_'+field)
            raise InputIssue(('SOURCE_MISSING_RAW_ROLE' if cell['state']=='SOURCE_MISSING' else cell['state'])+':'+field+':'+role)
        value=cell['value']
        if role=='at_x'and value<0:raise InputIssue('HELD_UNBOUND_NEGATIVE_AT_X_FALLBACK')
        if field=='cashneq'and value<0:raise InputIssue('SOURCE_PREPARER_NEGATIVE_CASH_NULL')
        self.branches.append('DIRECT_NATIVE_FIELD_'+field+':ROLE_'+role)
        return value

def merge(annual,quarterly):
    if annual['value']is None:return quarterly,'ANNUAL_NULL_TAKE_QUARTERLY'
    if quarterly['value']is not None and quarterly['reportperiod']>annual['reportperiod']:return quarterly,'FRESHER_NON_NULL_QUARTERLY'
    return annual,'ANNUAL_EQUAL_FRESHER_OR_QUARTERLY_NULL'
