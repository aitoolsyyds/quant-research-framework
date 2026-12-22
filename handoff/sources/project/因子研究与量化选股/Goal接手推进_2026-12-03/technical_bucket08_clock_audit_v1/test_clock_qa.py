from datetime import date,datetime,timezone,timedelta
from collections import Counter
from pathlib import Path
import json
from clock_qa import classify,counters,next_calendar
H=Path(__file__).resolve().parent
fixture=[dict(session_date='1997-12-30',close='1997-12-30T21:00:00+00:00'),dict(session_date='1997-12-31',close='1997-12-31T21:00:00+00:00'),dict(session_date='2010-01-08',close='2010-01-08T21:00:00+00:00'),dict(session_date='2010-01-11',close='2010-01-11T21:00:00+00:00'),dict(session_date='2025-12-31',close='2025-12-31T21:00:00+00:00'),dict(session_date='2026-01-02',close='2026-01-02T21:00:00+00:00')]
cal=next_calendar(fixture);assert date(1997,12,30)not in cal and cal[date(2025,12,31)]==datetime(2026,1,2,21,tzinfo=timezone.utc)
base=dict(date=date(2010,1,8),assumed_available_at=datetime(2010,1,11,21,tzinfo=timezone.utc),source_namespace_id=1,published_at=None,available_at=None,field_issue_mask=1023)
cases=[]
def test(name,patch,basebad,unknown=0,**want):
 c=counters(classify(dict(base,**patch),cal));assert c['base_clock_inconsistency_rows']==basebad and c['assumed_clock_unknown']==unknown,(name,c)
 for k,v in want.items():assert c[k]==v,(name,c)
 cases.append(name)
test('next_session_not_calendar_day',{},0,assumed_next_close_exact=1)
test('quality_bits_do_not_change_clock_category',{'field_issue_mask':0},0,assumed_next_close_exact=1)
test('same_session_close_is_nonmatch',{'assumed_available_at':datetime(2010,1,8,21,tzinfo=timezone.utc)},1,assumed_clock_nonmatching_calendar=1)
test('unknown_clock_is_separate_from_basebad',{'assumed_available_at':None},0,1)
test('outside_calendar_nonnull_is_one_bad',{'date':date(2010,1,9)},1,outside_frozen_calendar_observations=1)
test('outside_and_unknown_overlap_without_double_basebad',{'date':date(2010,1,9),'assumed_available_at':None},1,1)
test('actual_not_model',{'available_at':base['assumed_available_at']},0,actual_available_not_null=1)
test('published_must_remain_null',{'published_at':base['assumed_available_at']},0,actual_published_not_null=1)
test('namespace_separate',{'source_namespace_id':2},0,namespace_not_one=1)
test('same_instant_different_timezone',{'assumed_available_at':datetime(2010,1,12,8,tzinfo=timezone(timedelta(hours=11)))},0,assumed_next_close_exact=1)
test('naive_not_exact',{'assumed_available_at':datetime(2010,1,11,21)},1)
test('accepted_left_boundary_enforced',{'date':date(1997,12,30)},1)
for rows in [fixture[::-1],fixture[:-1]]:
 try:next_calendar(rows)
 except ValueError:cases.append('reject_unsorted_or_missing_end_successor')
 else:raise AssertionError('bad calendar accepted')
with (H/'TEST_RESULT.json').open('x')as f:json.dump(dict(status='14_ARTIFICIAL_CLOCK_SEMANTIC_CASES_PASSED',checks=len(cases),real_quote_reads=0,real_audit_started=False,formal_credit=0),f,indent=2)
print(len(cases),'artificial clock cases passed')
