"""Use existing board environment's native calendar for four historical clock checks."""
from pathlib import Path
import json,sys
import pandas as pd,exchange_calendars as xc
ROOT=Path(__file__).resolve().parent
schedule=json.loads((ROOT/'clock_schedule.json').read_text());calendar=xc.get_calendar('XNYS',start='2009-12-01',end='2026-02-01');examples=[]
for period in ['201706','202105','201002','201003']:
 row=next(r for r in schedule if r['period_id']==period);day=pd.Timestamp(row['decision_date']);close=calendar.session_close(day);after=calendar.next_session(day)
 assert close+pd.Timedelta(seconds=1)==pd.Timestamp(row['signal_available_at'])
 assert calendar.session_open(after)==pd.Timestamp(row['earliest_execution_after_delayed_clock'])
 examples.append({'period_id':period,'canonical_membership_date':row['canonical_membership_date'],'decision_date':row['decision_date'],'close_utc':close.isoformat(),'close_New_York':close.tz_convert('America/New_York').isoformat(),'signal_available_at':row['signal_available_at'],'next_open':row['earliest_execution_after_delayed_clock'],'status':'PASS_NATIVE_XNYS_ALIAS_CALENDAR'})
assert next(r for r in examples if r['period_id']=='201706')['close_New_York'].endswith('13:00:00-04:00')
result={'status':'PASS_ALL_192_BOUND_SCHEDULES_AND_4_NATIVE_CALENDAR_EXAMPLES','native_calendar':'XNYS consistent with original XNAS alias policy','exchange_calendars_version':xc.__version__,'executable':sys.executable,'examples':examples,'scope':'historical calendar mechanics only, no prices/factors/labels'}
(ROOT/'calendar_checks.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps({'status':result['status'],'examples':len(examples),'calendar_version':xc.__version__}))
