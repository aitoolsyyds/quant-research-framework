import context as C
import numpy as np
m={'2010-01':dict(node='DELAYED:201001',qualification_node=dict(known_at_model='2010-02-01T21:00:01+00:00'),raster=dict(path='ARTIFICIAL',bytes=0,sha256='ARTIFICIAL'),index=0,unknown=1)}
a={7:0};arr={'2010-01':np.array([1])};sig='2010-02-01T21:00:01+00:00'
q=C.ownmask(7,'2010-01',sig,m,a,arr);assert q['state']==1
for s in [0,2]:
 try:C.ownmask(7,'2010-01',sig,m,a,{'2010-01':np.array([s])})
 except AssertionError:pass
 else:raise AssertionError('OWN_NONELIGIBLE_ACCEPTED')
for unk in [0,1,21052]:
 assert C.independent_truth('EXCLUDED_AGE_LT12','EXCLUDE',None,unk)[0]=='SOURCE_NULL'
 assert C.independent_truth('x','PASS','SOURCE_NULL',unk)[0]=='SOURCE_NULL'
 assert C.producer_decision(dict(pre_filter_decision='EXCLUDE'),None,unk)[0]=='SOURCE_NULL'
 assert C.producer_decision(dict(pre_filter_decision='PASS'),'SOURCE_NULL',unk)[0]=='SOURCE_NULL'
for fn in [lambda:C.independent_truth('x','PASS','PENDING_REFERENCE_AND_RETURN_POLICY',0),lambda:C.producer_decision(dict(pre_filter_decision='PASS'),'PENDING_REFERENCE_AND_RETURN_POLICY',0)]:
 try:fn()
 except RuntimeError:pass
 else:raise AssertionError('NUMERIC_BRANCH_HIDDEN')
f=dict(native=7,month='2010-01',signal_available_at=sig,origin='REAL',source_version=C.SV,actual_available_at=None,actual_published_at=None,own_qualification=dict(state=1,known_at=sig),latest_input_available_at=sig,input_bundle=dict(sha256='ARTIFICIAL'))
ref=dict(path='ARTIFICIAL',bytes=0,sha256='ARTIFICIAL')
# Unrelated pool future clock must not enter sufficient-own-NULL metadata.
m['2010-01']['qualification_node']['known_at_model']='2099-01-01T00:00:00+00:00'
r=C.canonical(f,ref,ref,ref,0,'SOURCE_NULL','OWN_SOURCE_FILTER_EXCLUDES_OR_CONFIRMED_ABSENCE',q,None,m['2010-01'])
assert r['latest_input_available_at']==sig and 'rank_pool'not in r['source_evidence']
assert r['source_version']==C.SV and r['project_version']==C.PV and r['context_version']==C.CV and r['origin']=='REAL'and r['actual_available_at']is None
for field,bad in [('source_version','wrong'),('origin','ARTIFICIAL'),('latest_input_available_at','2099-01-01T00:00:00+00:00')]:
 g=dict(f);g[field]=bad
 try:C.canonical(g,ref,ref,ref,0,'SOURCE_NULL','OWN_SOURCE_FILTER_EXCLUDES_OR_CONFIRMED_ABSENCE',q,None,m['2010-01'])
 except AssertionError:pass
 else:raise AssertionError(field)
# Expected truth remains usable even if producer decision is broken.
C.producer_decision=lambda *args:('WRONG','WRONG')
assert C.independent_truth('EXCLUDED_AGE_LT12','EXCLUDE',None,1)[0]=='SOURCE_NULL'
print('PASS artificial own-mask, source/version, clock, independent-priority and numeric-branch rejection')
