"""Typed observation-date checks only; no HT/MAMA mathematics or payload reader."""
from datetime import date,datetime,time
import hashlib,json

def observation_date(value):
 if isinstance(value,datetime):
  if value.tzinfo is not None or value.time()!=time(0):raise ValueError('EXPECTED_NAIVE_MIDNIGHT_OBSERVATION_TIMESTAMP')
  return value.date()
 if type(value)is date:return value
 raise ValueError('EXPECTED_TYPED_OBSERVATION_DATE_NO_STRING_GUESS')

def validate_grid(rows,contract):
 dates=[observation_date(x['session_date'])for x in rows]
 if len(dates)!=contract['sessions_per_native']:raise ValueError('EXACT_CALENDAR_GRID_LENGTH')
 if len(set(dates))!=len(dates)or dates!=sorted(dates):raise ValueError('UNIQUE_SORTED_CALENDAR_GRID')
 if dates[0].isoformat()!=contract['first_session']or dates[-1].isoformat()!=contract['last_session']:raise ValueError('EXACT_CALENDAR_GRID_ENDPOINTS')
 digest=hashlib.sha256(json.dumps([d.isoformat()for d in dates],separators=(',',':')).encode()).hexdigest()
 if digest!=contract['calendar_axis_sha256']:raise ValueError('EXACT_CALENDAR_AXIS_BINDING')
 return dates

def select_registered_prefix(rows,seed,contract):
 validate_grid(rows,contract);start=date.fromisoformat(seed)
 if start.isoformat()!=seed or seed not in contract['registered_seed_starts']:raise ValueError('EXACT_REGISTERED_SEED')
 selected=[x for x in rows if observation_date(x['session_date'])>=start]
 if not selected or observation_date(selected[0]['session_date'])!=start:raise ValueError('SEED_MUST_EXIST_IN_DECLARED_GRID')
 return selected
