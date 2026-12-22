"""Independent clock counters, matching original D74 field meaning exactly."""
from datetime import date,datetime
from collections import Counter

def aware(v):
 if isinstance(v,datetime):d=v
 elif type(v)is str:
  try:d=datetime.fromisoformat(v)
  except ValueError:return None
 else:return None
 try:return d if d.tzinfo is not None and d.utcoffset()is not None and type(d.year)is int else None
 except (ValueError,TypeError):return None

def next_calendar(rows,start=date(1997,12,31),end=date(2025,12,31)):
 out={};previous=None
 for row in rows:
  d=date.fromisoformat(row['session_date']);at=aware(row['close'])
  if at is None or previous is not None and d<=previous:raise ValueError('FULL_XNAS_AXIS_UNSORTED_OR_NAIVE')
  if previous is not None and start<=previous<=end:out[previous]=at
  previous=d
 if not out or date(2025,12,31)not in out:raise ValueError('CALENDAR_NEEDS_NEXT_SESSION_AFTER_2025_END')
 return out

def classify(row,calendar):
 c=Counter(rows=1);d=row.get('date');at=row.get('assumed_available_at')
 if type(d)is str:
  try:d=date.fromisoformat(d)
  except ValueError:d=None
 if not isinstance(d,date)or isinstance(d,datetime):raise ValueError('SOURCE_DATE32_REQUIRED')
 if d not in calendar:c['outside_frozen_calendar_observations']+=1
 if at is None:c['assumed_clock_unknown']+=1
 elif d in calendar:
  typed=aware(at)
  if typed is not None and typed==calendar[d]:c['assumed_next_close_exact']+=1
  else:c['assumed_clock_nonmatching_calendar']+=1
 if row.get('source_namespace_id')!=1 or type(row.get('source_namespace_id'))is not int:c['namespace_not_one']+=1
 if row.get('published_at')is not None:c['actual_published_not_null']+=1
 if row.get('available_at')is not None:c['actual_available_not_null']+=1
 return c

def counters(counts):
 keys=['rows','outside_frozen_calendar_observations','assumed_clock_nonmatching_calendar','assumed_clock_unknown','assumed_next_close_exact','namespace_not_one','actual_published_not_null','actual_available_not_null']
 c={k:int(counts.get(k,0))for k in keys}
 c['base_clock_inconsistency_rows']=c['outside_frozen_calendar_observations']+c['assumed_clock_nonmatching_calendar']
 return c
