"""Definition-driven dependency metadata; never a state-only substitute for numeric branch."""
def shift(month,lag):
 y,m=map(int,month.split('-'));i=y*12+m-1-lag;return f'{i//12:04d}-{i%12+1:02d}'
def required(month):
 return dict(rank_nodes=[dict(label='MomVol_Q10_short',month=month,qualification='FULL21052_DELAYED_NODE_AT_OUTPUT_MONTH',fields=dict(price_index=[shift(month,k)for k in range(6,0,-1)])),dict(label='MomVol_Q3_meanvol6_min5',month=month,qualification='SAME_FULL21052_DELAYED_NODE_AT_OUTPUT_MONTH',fields=dict(monthly_volume=[shift(month,k)for k in range(5,-1,-1)]))],historical_rank_qualification_nodes=[],historical_field_policy='Apply these calendar leaf requirements to every current qualified reference native, no own-obs24 filtering',obs24_role='OUTPUT_ONLY_AFTER_BOTH_QCUT_CALLS')

def producer_state(own,pool_unknown):
 if own=='SOURCE_NULL':return 'SOURCE_NULL','SUFFICIENT_ORIGINAL_OWN_NULL'
 assert own in ['HELD','PENDING_REFERENCE']and type(pool_unknown)is int and pool_unknown>=0
 if pool_unknown>0:return 'HELD','INCOMPLETE_FULL_REFERENCE_QUALIFICATION'
 return 'REQUIRES_ORIGINAL_NUMERICAL_BRANCH','FULL_POOL_QUALIFIED_EXECUTE_MOMVOL_FIELDS_QCUT_AND_OUTPUT_COUNT_GATE'
