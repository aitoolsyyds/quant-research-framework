"""Memory-only event/axis transaction tests. No shared writer called."""
from copy import deepcopy
import json
import post as P
L=P.L
old=dict(accepted_full_project_sources=2,D53_milestone=dict(keys=489677,states=dict(HELD=489677)),other_axis=dict(keys=17))
state={'raw':{L.PROGRESS:json.dumps(old).encode(),L.EVENTS:b'{"event":"OLD_D53_FULL_PROJECT_ACCEPTED","sources":2}\n',L.INDEX:b'KEEP_FISCAL_INDEX\x00\xff'}}
r=dict(task=P.TASK,evidence=dict(path='ARTIFICIAL',bytes=1,sha256='test'),binding=dict(path='ARTIFICIAL_BIND',bytes=1,sha256='test'),check={},output={},states=P.COUNTS,keys=P.TOTAL)
before=deepcopy(state);added,after=P.changes(None,state,[r]);assert added==[P.TASK]and state==before
p=json.loads(after[L.PROGRESS]);assert {k:v for k,v in p.items()if k!=P.AXIS}==old
assert after[L.INDEX]==before['raw'][L.INDEX]and after[L.EVENTS].startswith(before['raw'][L.EVENTS])
assert p[P.AXIS]['percent']==100 and p[P.AXIS]['accepted_usable_factor_definitions']==0 and p[P.AXIS]['reference_pool_unresolved']and p[P.AXIS]['return_policy_unresolved']
assert P.changes(None,{'raw':after},[r])==([],{})
bad=deepcopy(r);bad['evidence']['sha256']='different'
try:P.changes(None,{'raw':after},[bad])
except ValueError as e:assert str(e)=='ALREADY_ACCEPTED_FAM_EVIDENCE_DRIFT'
else:raise AssertionError('EVIDENCE_DRIFT_ADMITTED')
assert P.changes(None,state,[])==([],{})
print('PASS memory transaction, duplicate no-op, evidence drift rejection, old milestone/index byte preservation')

badstate=deepcopy(state);badstate['raw'][L.EVENTS]+=(json.dumps(dict(event='OTHER',task=P.TASK))+'\n').encode()
try:P.changes(None,badstate,[r])
except ValueError as e:assert str(e)=='TASK_ALREADY_USED_BY_DIFFERENT_EVENT'
else:raise AssertionError('TASK_COLLISION_ACCEPTED')
