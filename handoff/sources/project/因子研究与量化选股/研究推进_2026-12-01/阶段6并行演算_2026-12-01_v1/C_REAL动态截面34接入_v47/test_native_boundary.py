from native033_overlay import NativeRuntime
from runtime import RealContext
from pathlib import Path
import json,os
rt=NativeRuntime();ids=['SHARADAR:99001','SHARADAR:99002'];cal=[dict(period_id='2020-12-31',close_at='2020-12-31T21:00:00+00:00',input_ready_at='2021-01-04T21:00:00+00:00')];pools=[dict(members=ids,expected_members=ids,unknown_candidates=[],known_at=cal[0]['close_at'],bound=True,source_binding='SYNTHETIC')];sc=dict(period_id='2020-12-31',asof_index=0,signal_available_at=cal[0]['input_ready_at'],output_ids=ids,eligibility_known_at=cal[0]['close_at']);ctx=RealContext(ids,cal,pools,sc,'daily',test_only=True);ctx.leaf_provider=lambda p,t,f:(10. if f=='close' else 10.+ids.index(p)*10,'VALID',cal[t]['input_ready_at'],('SYNTHETIC',p,t,f));seen=[];core=rt.c.CORE33.calculate
def spy(rows,keys):
 seen.append(([r['security_id'] for r in rows],keys));return core(rows,keys)
rt.c.CORE33.calculate=spy;z=rt.calculate('FORMULAIC101:033',ctx);assert [r['raw'] for r in z['rows']]==[.5,1.] and seen==[(ids,ids)] and all(r['execution_version']=='C47_REAL_NATIVE033_KEY_BOUNDARY_V1_1' for r in z['rows']);(Path(__file__).parent/'native_boundary_test_result.json').write_text(json.dumps(dict(status='PASS_NATIVE_ID_NO_ALIAS',PID=os.getpid(),spy_calls=seen,raw=[r['raw'] for r in z['rows']],synthetic_only=True,real_source_reads=0),indent=2)+'\n');print('NATIVE_BOUNDARY_PASS',os.getpid())
