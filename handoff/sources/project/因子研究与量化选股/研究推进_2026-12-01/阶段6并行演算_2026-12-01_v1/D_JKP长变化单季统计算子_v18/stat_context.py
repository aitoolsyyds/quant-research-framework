from flow_context import PurposeContext as BaseContext,BalanceContext,InputIssue,merge,strict_four_quarters
class PurposeContext(BaseContext):
 def __init__(self,records,target,dimension):super().__init__(records,target,dimension);self.statistics={};self.logical_nulls=[]
 def quarter(self,field,lag):
  m=self.target-lag
  if m not in self.records:
   self.logical_nulls.append({'field':field,'calendar_lag':lag,'report_month':m,'state':'LOGICAL_SOURCE_JOIN_NULL_CLOSED_DECLARED_SELECTOR','physical_ordinal':None,'enum':None});return None
  try:return BalanceContext.read(self,field,lag)
  except InputIssue as exc:
   if exc.code.startswith('SOURCE_MISSING_RAW_ROLE'):
    if field=='ncfo':raise InputIssue('HELD_QUARTER_NCFO_FALLBACK_IBQ_DP_WCAPT_UNBOUND')
    return None
   raise
