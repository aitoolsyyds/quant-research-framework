"""Reuse the original MONTH61 reducer and durable journal with the exact adopted evidence."""
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
from types import FunctionType

from proof import B, CONTRACT, FULL_SHA, KEYS, SAMPLE_SHA, SAMPLES, SCOPE, Pending, need, pin

PATH = B.Original.PIPE/'validation/month61_annual_posting_v2/post.py'
SHA = 'cbe05d4b7e7f283f8e15074fd4aee14cf1a57a59d56e621f0bef4016cd96637f'
need(pin(PATH)['sha256'] == SHA, 'ORIGINAL_MONTH61_ANNUAL_POSTER_CHANGED')
spec = spec_from_file_location('_month29_original_annual_publisher', PATH)
original = module_from_spec(spec)
spec.loader.exec_module(original)
L, CTL, WORK, AXIS, EVENT = original.L, original.shared.CTL, original.shared.WORK, original.shared.AXIS, original.EVENT
snapshot = original.shared.snapshot


def frozen_inventory():
    inv, ref = original.shared.doc(original.shared.INVENTORY, original.shared.INV_SHA)
    row, = (x for x in inv['rows'] if (x['bucket'], x['year']) == (29, 2012))
    need(row['route'] == 'WAIT_B101_EXPECTATION_AND_ADOPTION' and not row['official_receipts']
         and (row['keys'], row['source_expectation_keys'], row['full_key_sha256'],row['source_expectation_keys_sha256']) ==
         (KEYS,SAMPLES,FULL_SHA,SAMPLE_SHA), 'ORIGINAL_UNBOOKED_EXACT_FROZEN_MONTH29')
    return ref


def digests(state):
    return {name: sha256(raw).hexdigest() for name, raw in state['raw'].items()}


def totals(state):
    row = json.loads(state['raw'][L.PROGRESS])[AXIS]
    return [row['accepted_bucket_years'],row['accepted_keys']]


def entries(state):
    return [json.loads(row) for row in state['raw'][L.EVENTS].splitlines()]


def slot_events(state):
    return [e for e in entries(state) if SCOPE in (e.get('slots') or ()) or e.get('task_id') == SCOPE
            or e.get('bucket_year') == '29_2012']


def exact_existing(state, record):
    rows = slot_events(state)
    if rows:
        need(len(rows) == 1 and rows[0]['event'] == EVENT and rows[0]['slots'] == [SCOPE]
             and rows[0]['evidence'] == record, 'FOREIGN_OR_DRIFTED_MONTH29_FORMAL_EVENT_PRESERVE')
        return rows[0]
    return None


def plan(ctl, state, record):
    need(record['scope'] == SCOPE and record['formal_keys'] == KEYS and record['independent_samples'] == SAMPLES
         and record['full_key_sha256'] == FULL_SHA and record['sample_key_sha256'] == SAMPLE_SHA
         and record['acceptance_contract'] == CONTRACT, 'EXACT_MONTH29_MULTI_OWNER_FORMAL_SCOPE')
    existing = exact_existing(state, record)
    added, projected = original.changes(ctl, state, [record])
    expected = [] if existing else [SCOPE]
    need(added == expected, 'ORIGINAL_MONTH29_REDUCER_ADOPTION_COUNTS_CHANGED')
    if added:
        a, b = totals(state), totals({'raw': projected})
        invariant(state, {'raw': projected})
        need(b == [a[0]+1,a[1]+KEYS], 'EXACT_MONTH29_ONE_YEAR_DELTA')
    return added, projected


def invariant(before, after):
    a, b = (json.loads(s['raw'][L.PROGRESS]) for s in (before,after))
    need(before['raw'][L.INDEX] == after['raw'][L.INDEX]
         and {k:v for k,v in a.items() if k != AXIS} == {k:v for k,v in b.items() if k != AXIS}
         and after['raw'][L.EVENTS].startswith(before['raw'][L.EVENTS]), 'NON_MONTH_AXIS_OR_EXISTING_HISTORY_CHANGED')


def verify_pending(ctl, work, record, approved_before, reviewed_snapshot):
    path = work/'active.json'
    if not path.is_file():
        return None
    entry = json.loads(path.read_bytes())
    need(entry['tasks'] == [SCOPE] and entry['ctl'] == str(ctl) and entry['before'] == approved_before,
         'FOREIGN_PENDING_FORMAL_JOURNAL_PRESERVE')
    expected = {'raw': {name:L.read(work/'staging'/name) for name in L.NAMES}}
    need(digests(expected) == entry['after'] and exact_existing(expected,record) is not None,
         'PRESERVE_DIFFERENT_PENDING_MONTH29_EVIDENCE')
    _, projected = plan(ctl, reviewed_snapshot, record)
    invariant(reviewed_snapshot, expected)
    extra = expected['raw'][L.EVENTS][len(reviewed_snapshot['raw'][L.EVENTS]):].splitlines()
    need(len(extra) == 1 and json.loads(extra[0]) == exact_existing(expected, record)
         and expected['raw'][L.PROGRESS] == projected[L.PROGRESS], 'ACTUAL_RECOVERY_MUST_BE_EXACT_ORIGINAL_PROJECTION')
    return entry


def post(ctl, work, record, reviewed_snapshot, *, hook=lambda _:None):
    approved_before = digests(reviewed_snapshot)
    def changes(inner_ctl, staged, records):
        need(records == [record], 'NO_MIXED_FORMAL_SCOPE')
        return plan(inner_ctl, staged, record)
    commit = FunctionType(L.commit.__code__, L.commit.__globals__ | {'changes': changes})
    with L.writer(work):
        pending = verify_pending(ctl, work, record, approved_before, reviewed_snapshot)
        recovered = L.recover(ctl, work) if pending else None
        old = snapshot(ctl)
        existing = exact_existing(old, record)
        if existing is None and digests(old) != approved_before:
            raise Pending('CURRENT_ORIGINAL_BOOKS_MOVED_REVIEW_EXACT_NEW_BASELINE')
        added = commit(ctl,work,old,[record],before_replace=hook)
        final = snapshot(ctl)
        invariant(old,final)
        need(exact_existing(final,record) is not None and len(added or recovered or []) <= 1
             and sum(map(bool,(added,recovered))) <= 1, 'EXACTLY_ONCE_MONTH29_FORMAL_RECONCILIATION')
        return {'added':added, 'recovered':recovered or [], 'axis_before':totals(old), 'axis_after':totals(final),
                'files':digests(final), 'event':exact_existing(final,record)}
