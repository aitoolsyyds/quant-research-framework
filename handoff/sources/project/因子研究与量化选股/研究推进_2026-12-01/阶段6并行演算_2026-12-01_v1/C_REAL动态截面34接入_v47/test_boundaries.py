from runtime import Runtime,RealContext
from pathlib import Path
import json,os
rt=Runtime();ids=['SHARADAR:99001','SHARADAR:99002'];cal=[dict(period_id='2020-12-31',close_at='2020-12-31T21:00:00+00:00',input_ready_at='2021-01-04T21:00:00+00:00')];pool=[dict(members=ids,expected_members=ids,unknown_candidates=[],known_at=cal[0]['close_at'],bound=True,source_binding='SYNTHETIC_ONLY')];schedule=dict(period_id='2020-12-31',asof_index=0,signal_available_at=cal[0]['input_ready_at'],output_ids=ids,eligibility_known_at=cal[0]['close_at']);checks=[]
def context():
 c=RealContext(ids,cal,pool,schedule,'daily',test_only=True);c.leaf_provider=lambda p,t,f:(float(10 if f=='close' else 20+ids.index(p)),'VALID',cal[t]['input_ready_at'],('SYNTHETIC',p,t,f));return c
for state,at,expected in [('UNKNOWN_UNIT',cal[0]['input_ready_at'],'HELD'),('VALID','2021-01-04T21:00:01+00:00','HELD'),('VALID',None,'HELD'),('SOURCE_NULL',cal[0]['input_ready_at'],'NULL')]:
 c=context();c.leaf_provider=lambda p,t,f,s=state,a=at:(None if s!='VALID' else 10.,s,a,('SYNTHETIC',p,t,f));z=rt.calculate('FORMULAIC101:033',c);assert all(r['status']==expected and r['raw'] is None for r in z['rows']);checks.append([state,at,expected])
c=context();c.dto['pools'][0]['unknown_candidates']=['UNRESOLVED_REQUIRED_ROSTER'];assert all(r['status']=='HELD' for r in rt.calculate('FORMULAIC101:033',c)['rows']);checks.append('UNRESOLVED_REQUIRED_ROSTER_HELD')
try:rt.calculate('FORMULAIC101:031',context());raise AssertionError('not refused')
except ValueError as e:assert str(e)=='EXACT34_SOURCE_ONLY';checks.append('NO_SCOPE_FALLBACK')
r=dict(status='PASS',PID=os.getpid(),checks=checks,synthetic_only=True,paid_body_reads=0);(Path(__file__).parent/'boundary_result.json').write_text(json.dumps(r,indent=2)+'\n');print('BOUNDARY_PASS',len(checks))
