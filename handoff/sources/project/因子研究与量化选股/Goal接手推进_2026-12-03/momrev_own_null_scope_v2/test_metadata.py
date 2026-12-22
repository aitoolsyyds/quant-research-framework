import run as R
import numpy as np
T='2010-02-01T21:00:01+00:00';ref=dict(path='ARTIFICIAL',bytes=0,sha256='ARTIFICIAL')
m={'2010-01':dict(node='DELAYED:201001',qualification_node=dict(known_at_model=T),raster=ref,index=0,unknown=9)};axis={7:0};arr={'2010-01':np.array([1])};q=R.F.ownmask(7,'2010-01',T,m,axis,arr)
for val in [0,2]:
 try:R.F.ownmask(7,'2010-01',T,m,axis,{'2010-01':np.array([val])})
 except AssertionError:pass
 else:raise AssertionError('OWNMASK_NOT1')
b=dict(native=7,month='2010-01',points=[dict(lag=j,month='2009-01',event_ready_at='2099-01-01T00:00:00+00:00'if j!=37 else'2007-01-01T00:00:00+00:00',observation='UNKNOWN'if j!=37 else'CONFIRMED_ABSENT',row=None)for j in R.kernel.LAGS],snapshot_id='ARTIFICIAL',signal_available_at=T,latest_input_available_at=T,own_qualification=q,source_fact=dict(artifact=ref,line=0),input_pins={},input_ready=ref,prefix_clock_verification='ARTIFICIAL_INHERITED_ACCEPTED_FACT')
a=dict(state_candidate='SOURCE_NULL',reason='OWN_REQUIRED_STRICT_INDEX_KNOWN_INVALID',witness_lag=37,endpoint_states=['UNKNOWN_CLOCK']*30+['KNOWN_DOMAIN_INVALID'])
r=R.canonical(b,a);assert len(r['necessary_own_index_dependencies'])==1 and r['necessary_own_index_dependencies'][0]['lag']==37
assert r['latest_input_available_at']==T and r['actual_available_at']is r['actual_published_at']is None and r['source_version']==R.SV and r['project_version']==R.PV and r['context_version']==R.CV and r['origin']=='REAL'
assert r['whole_reference_pool_used']is False and r['source_fact']['line']==0 and r['formal_credit']==0
print('PASS artificial canonical source/version/clock/lineage, ownmask0/2 rejection, unrelated-unknown clock not a NULL dependency')

from copy import deepcopy
bad=deepcopy(b);bad['points'][-1]['event_ready_at']='2099-01-01T00:00:00+00:00'
try:R.canonical(bad,a)
except AssertionError:pass
else:raise AssertionError('NECESSARY_FUTURE_CLOCK_ACCEPTED')
