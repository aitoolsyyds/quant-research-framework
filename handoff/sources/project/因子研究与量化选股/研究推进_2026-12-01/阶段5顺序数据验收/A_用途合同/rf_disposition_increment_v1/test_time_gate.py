from pathlib import Path
import json,gzip
from time_gate import evaluate_time,RFTimeInputError,PURPOSE,ROUTE
O=Path(__file__).resolve().parent;results=[]
def check(name,dates,clock,status,**kw):
 r=evaluate_time(dates,clock,purpose=kw.pop('purpose',PURPOSE),**kw);assert r['status']==status,(name,r);assert r['historical_vendor_available_at'] is None and r['historical_published_available_at'] is None;results.append({'case':name,'expected':status,'actual':r});return r
check('same_month_unfinished',['2020-01-15'],'2020-01-31T21:00:01Z','BLOCKED_UNCOMPLETED_DEPENDENCY_MONTH')
check('month_complete_but_no_first_session_close',['2020-01-15'],'2020-02-01T05:00:00Z','BLOCKED_BEFORE_RESEARCH_USE_NOT_BEFORE')
check('first_session_close_before',['2020-01-15'],'2020-02-03T20:59:59.999999Z','BLOCKED_BEFORE_RESEARCH_USE_NOT_BEFORE')
r=check('first_session_close_exact',['2020-01-15'],'2020-02-03T21:00:00Z','ALLOWED_LIMITED_RETROSPECTIVE_TIME_GATE_ONLY');assert r['research_use_not_before']=='2020-02-03T21:00:00+00:00';assert r['economic_dependency_end']=='2020-02-01T04:59:59.999999+00:00';assert r['dependency_months']==['202001']
check('first_session_close_after',['2020-01-15'],'2020-02-03T21:00:00.000001Z','ALLOWED_LIMITED_RETROSPECTIVE_TIME_GATE_ONLY')
r=check('equivalent_eastern_offset',['2020-01-15'],'2020-02-03T16:00:00-05:00','ALLOWED_LIMITED_RETROSPECTIVE_TIME_GATE_ONLY');assert r['decision_at']=='2020-02-03T21:00:00+00:00'
check('cross_month_latest_month_incomplete',['2020-01-31','2020-02-01'],'2020-02-03T21:00:00Z','BLOCKED_UNCOMPLETED_DEPENDENCY_MONTH')
check('cross_month_completed_but_latest_first_close_before',['2020-01-31','2020-02-28'],'2020-03-02T20:59:59Z','BLOCKED_BEFORE_RESEARCH_USE_NOT_BEFORE')
r=check('cross_month_max_dependency',['2020-02-28','2020-01-31','2020-02-28'],'2020-03-02T21:00:00Z','ALLOWED_LIMITED_RETROSPECTIVE_TIME_GATE_ONLY');assert r['dependency_months']==['202001','202002'];assert r['research_use_not_before']=='2020-03-02T21:00:00+00:00'
r=check('DST_month',['2020-03-15'],'2020-04-01T20:00:00Z','ALLOWED_LIMITED_RETROSPECTIVE_TIME_GATE_ONLY');assert r['economic_dependency_end']=='2020-04-01T03:59:59.999999+00:00'
r=check('first_next_month_halfday',['2023-06-30'],'2023-07-03T17:00:00Z','ALLOWED_LIMITED_RETROSPECTIVE_TIME_GATE_ONLY');assert r['research_use_not_before']=='2023-07-03T17:00:00+00:00'
r=check('year_end_holiday',['2025-12-31'],'2026-01-02T21:00:00Z','ALLOWED_LIMITED_RETROSPECTIVE_TIME_GATE_ONLY');assert r['research_use_not_before']=='2026-01-02T21:00:00+00:00'
check('strict_as_published_stays_blocked',['2020-01-31'],'2026-11-30T21:00:00Z','BLOCKED_PURPOSE_STRICT_AS_PUBLISHED_OR_LIVE_NOT_APPROVED',purpose='strict_as_published')
check('live_stays_blocked',['2020-01-31'],'2026-11-30T21:00:00Z','BLOCKED_PURPOSE_STRICT_AS_PUBLISHED_OR_LIVE_NOT_APPROVED',purpose='live')
check('daily_RF_cannot_substitute',['2020-01-31'],'2020-02-03T21:00:00Z','BLOCKED_UNAPPROVED_ROUTE',route_id='FRENCH_DAILY')
check('missing_calendar',['2020-01-31'],'2020-02-03T21:00:00Z','WAIT_MISSING_CALENDAR',calendar_path=O/'absent_calendar.csv.gz')
fixture=O/'unapproved_calendar_fixture.csv.gz'
with gzip.open(fixture,'wt') as f:f.write('session_date,close\n2020-02-03,2020-02-03T20:00:00Z\n')
check('unbound_calendar_cannot_change_gate',['2020-01-31'],'2020-02-03T21:00:00Z','WAIT_UNBOUND_CALENDAR',calendar_path=fixture)
check('before_approved_calendar_scope',['1997-11-20'],'1997-12-02T21:00:00Z','WAIT_CALENDAR_SCOPE')
check('beyond_calendar_next_session',['2026-12-30'],'2027-01-04T21:00:00Z','WAIT_NEXT_MONTH_SESSION')
check('month_missing_fixed_vintage',['2026-10-15'],'2026-11-02T21:00:00Z','WAIT_RF_MONTH_OUTSIDE_FIXED_VINTAGE')
for name,dates,clock in [('naive_clock',['2020-01-31'],'2020-02-03T21:00:00'),('invalid_clock',['2020-01-31'],'bad'),('empty_dependencies',[],'2020-02-03T21:00:00Z'),('non_iso_observation',['20200131'],'2020-02-03T21:00:00Z'),('invalid_date',['2020-02-30'],'2020-03-03T21:00:00Z'),('boolean_date',[True],'2020-03-03T21:00:00Z')]:
 try:evaluate_time(dates,clock,purpose=PURPOSE)
 except RFTimeInputError as e:results.append({'case':name,'expected':'RFTimeInputError','actual_error':str(e)})
 else:raise AssertionError(name)
(O/'boundary_checks.json').write_text(json.dumps({'status':'PASS_TIME_INTERFACE_MECHANICS_ONLY','tests':len(results),'cases':results,'publication_evidence_created':False,'factor_values_computed':False},ensure_ascii=False,indent=2)+'\n');print('PASS',len(results),'meaningful time/input boundary checks; no RF or factor computation')
