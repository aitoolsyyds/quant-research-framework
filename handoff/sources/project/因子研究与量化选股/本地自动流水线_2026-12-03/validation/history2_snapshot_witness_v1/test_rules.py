"""Literal boundaries for the native/window evidence reducer."""
from datetime import datetime
from witness import ABSENT, UNKNOWN, BOUND, classify

cut=datetime.fromisoformat('2010-02-01T21:00:00+00:00')
months=['2008-08','2009-07']
base=dict(role='RETAINED_REPORT_CANDIDATE',binding=BOUND,reportperiod='2008-08-31',
          model_clock='2010-02-01T21:00:00+00:00')

def state(*rows):
    return classify(list(rows),months,cut)[0]

assert state()==ABSENT
assert state(base)=='VISIBLE_ARY_CANDIDATE_IN_ROLE_WINDOW'
assert state(base|dict(reportperiod='2009-07-31'))=='VISIBLE_ARY_CANDIDATE_IN_ROLE_WINDOW'
assert state(base|dict(reportperiod='2009-08-01'))==ABSENT
assert state(base|dict(model_clock='2010-02-01T21:00:01+00:00'))==ABSENT
assert state(base|dict(model_clock=None))==UNKNOWN
assert state(base|dict(reportperiod=None,model_clock=None))==UNKNOWN
assert state(base|dict(role='DECODED_DIFFERENT_NATIVE_DIAGNOSTIC',model_clock=None))==ABSENT
assert state(base|dict(role='POTENTIAL_NATIVE_OR_UNSCOPED_REPORT',reportperiod=None))==UNKNOWN
assert state(base,base|dict(binding='HELD_REPORT_CONTEXT_OR_CLOCK'))==UNKNOWN
assert state(base|dict(role='POTENTIAL_NATIVE_OR_UNSCOPED_REPORT',reportperiod='2008-07-31',model_clock=None))==ABSENT
print('11 literal snapshot-window rules passed')
