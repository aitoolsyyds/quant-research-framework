from datetime import date,datetime
from pathlib import Path
import hashlib,json,os
from ht_grid_contract import observation_date,validate_grid,select_registered_prefix
H=Path(__file__).resolve().parent;ds=['2020-12-29','2020-12-30','2020-12-31'];c=dict(sessions_per_native=3,first_session=ds[0],last_session=ds[-1],calendar_axis_sha256=hashlib.sha256(json.dumps(ds,separators=(',',':')).encode()).hexdigest(),registered_seed_starts=['2020-12-30']);rows=[dict(session_date=datetime.fromisoformat(x))for x in ds];checks=[]
assert str(rows[-1]['session_date'])!='2020-12-31';assert observation_date(rows[-1]['session_date'])==date(2020,12,31);checks.append('old_timestamp_string_counterexample_fixed')
assert len(validate_grid(rows,c))==3;assert len(select_registered_prefix(rows,'2020-12-30',c))==2;checks.append('same_typed_axis_and_seed')
assert validate_grid([dict(session_date=date.fromisoformat(x))for x in ds],c)==[date.fromisoformat(x)for x in ds];checks.append('explicit_date_scalar')
for label,fn in [('missing',lambda:validate_grid(rows[:-1],c)),('duplicate',lambda:validate_grid([rows[0],rows[0],rows[2]],c)),('reordered',lambda:validate_grid(list(reversed(rows)),c)),('intraday',lambda:observation_date(datetime(2020,12,31,1))),('aware',lambda:observation_date(datetime.fromisoformat('2020-12-31T00:00:00+00:00'))),('string',lambda:observation_date('2020-12-31')),('wrong_seed',lambda:select_registered_prefix(rows,'2020-12-29',c)),('changed_axis',lambda:validate_grid([dict(session_date=datetime(2020,12,28)),rows[1],rows[2]],dict(c,first_session='2020-12-28')))]:
 try:fn()
 except ValueError:checks.append(label)
 else:raise AssertionError(label)
(H/'artificial_grid_result.json').write_text(json.dumps(dict(status='PASS_TYPED_GRID_PUBLIC_ONLY',PID=os.getpid(),checks=checks,REAL_payload_reads=0,HT_math_calls=0),indent=2)+'\n');print('PASS_TYPED_GRID',len(checks))
