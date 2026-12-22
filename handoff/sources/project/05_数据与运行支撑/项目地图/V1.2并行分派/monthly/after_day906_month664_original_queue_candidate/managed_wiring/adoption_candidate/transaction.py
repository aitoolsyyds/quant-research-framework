"""Use the accepted joint journal for daily04/month43 and exact projected totals."""
from reuse import bind

bind(globals(), "transaction.py", (
    ('HERE.parent / "managed_pair_candidate"', 'HERE.parent', 1),
    ('{DAY: 62856, MONTH: 27999}', '{DAY: 61818, MONTH: 25010}', 1),
    ('BEFORE = {DAY_AXIS: [905, 54030066], MONTH_AXIS: [663, 19093915]}',
     'BEFORE = {DAY_AXIS: [906, 54092922], MONTH_AXIS: [664, 19121914]}', 1),
    ('AFTER = {DAY_AXIS: [906, 54092922], MONTH_AXIS: [664, 19121914]}',
     'AFTER = {DAY_AXIS: [907, 54154740], MONTH_AXIS: [665, 19146924]}', 1),
))
