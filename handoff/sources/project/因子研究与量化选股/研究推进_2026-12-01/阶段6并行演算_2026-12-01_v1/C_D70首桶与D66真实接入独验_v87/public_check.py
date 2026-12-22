"""Synthetic check of reference arithmetic, masks, nominal and seam."""
import expected as e
import numpy as np
days=['2020-12-30','2020-12-31','2021-01-04','2021-01-05','2021-02-01']
s=[dict(session_date=d,close=d+'T21:00:00+00:00') for d in days]
raw={
 'native_security_id': [72]*4,'date':[e.int_day(d) for d in days[:4]],
 'source_row_id':[41,42,51,52],'carrier_physical_ordinal':[9,10,12,13],
 'assumed_available_at':[e.ns(d['close']) for d in s[1:]],'closeadj':[10.,20.,30.,31.],
 'closeunadj':[99.,98.,111.,112.],'field_issue_mask':[0,0,0,8]
}
r={k:(np.array(x),np.ones(4,bool)) for k,x in raw.items()}
score=e.ns(s[-1]['close'])
g,o,en,mask,ok,clock=e.market_positions(r,s,score)
b,j=e.beta(r,g,o,mask,ok,clock,score)
assert j==1 and b['price_index_return'][0][0]==0.5 and b['previous_source_row_id'][0][0]==42
m=e.months(r,g,{72},en,mask,ok,clock)
assert m['source_daily_rows'][0].tolist()==[2,2]
assert m['monthly_price_index_return_last_observed'][0][1]==31/20-1
assert m['last_observed_closeunadj'][0].tolist()==[98.,112.]
bad=dict(r,field_issue_mask=(np.array([0,0,32,0]),r['field_issue_mask'][1]))
g,o,en,mask,ok,clock=e.market_positions(bad,s,score)
b,j=e.beta(bad,g,o,mask,ok,clock,score)
assert b['return_status'][0].tolist()==[3,4] and b['price_index_return'][1].tolist()==[False,False]
print('C87 synthetic reference checks PASS')
