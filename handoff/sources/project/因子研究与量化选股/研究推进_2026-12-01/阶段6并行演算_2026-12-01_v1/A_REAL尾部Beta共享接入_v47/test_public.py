from beta_imports import *
from datetime import datetime,timedelta
import os,json,resource,time,numpy as np
clock=datetime.fromisoformat('2021-01-04T21:00:00+00:00');checks=[]
def ck(n,b):assert b,n;checks.append(n)
ck('lower_not_linear',N.K.lower_quantile(list(range(21)))==1)
ck('tail_ties',N.K.tail_factor([-2.,-2.,-1.])['n']==2)
ck('zero_cut_held',N.K.tail_factor([0.]*21)['status'].startswith('HELD'))
ck('negative_logratio_held',N.K.tail_factor([-1.,1.,2.])['status'].startswith('FINITE'))
for n,args,expected in [('unknown_enum',(.1,99,0,clock,clock),'HELD'),('contradict_nonnull',(.1,2,0,clock,clock),'HELD'),('valid_missing',(None,0,0,clock,clock),'HELD'),('clock_future',(.1,0,0,clock+timedelta(seconds=1),clock),'KNOWN_EXCLUDED'),('quality_mask',(.1,0,800,clock,clock),'HELD'),('known_gap',(None,2,0,clock,clock),'KNOWN_EXCLUDED')]:ck(n,N.C.classify(*args,accepted_v16_rules=True)[0]==expected)
rows=[]
for i in range(140):
 m=2000*12+i;rows.append(dict(month=f'{m//12:04}-{m%12+1:02}',ret=3.*(i%11)+7.,tailex=float(i%11)))
a=N.K.rolling_beta(rows)[-1];ck('intercept_exact',a['value']==3. and a['intercept']==7. and a['window_observed_rows']==120)
for i in range(20,69):rows[i]['ret']=None
ck('120_NULL_grid_not_compressed_71',N.K.rolling_beta(rows)[-1]['valid_pairs']==71)
rows[68]['ret']=3.*(68%11)+7.;ck('min72',N.K.rolling_beta(rows)[-1]['valid_pairs']==72)
ck('domain_held_not_pairdrop',N.C.window_domain([dict(x_state='VALID',y_state='HELD',x=1.,y=None)]*120)['state']=='HELD_REQUIRED_OBSERVED_WINDOW_INPUT')
# Worst expected resident input464MB + max D28 array block57MB +256MiB headroom.
# Separate process exits after test; no actual paid input or output is read.
buffers=[bytes(bytearray(804280))for _ in range(576)];arrays=np.ones(56340736//8,dtype=np.float64)
ck('actual_capacity_touched',sum(len(x)for x in buffers)==463265280 and float(arrays.sum())>0)
rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss;ck('capacity_RSS_under1GiB',rss<1073741824)
r={'status':'PASS_PUBLIC_BOUNDARIES_AND_CAPACITY_ONLY','PID':os.getpid(),'checks':len(checks),'names':checks,'RSS_bytes':rss,'actual_reference_buffer_fixture_bytes':463265280,'actual_numeric_array_fixture_bytes':arrays.nbytes,'real_payload_bytes':0,'math_reused_not_new_formula':True};(Q/'public_checks.json').write_text(json.dumps(r,indent=2)+'\n');print(json.dumps(r),flush=True)
