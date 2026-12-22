"""Bind the month candidate to the live three books after a confirmed Daily59 append."""
from datetime import datetime
from hashlib import sha256
import json
from pathlib import Path
import sys

from rehearse import digests, exercise, guard, original_03_controls, writer
from readback import HERE, KEYS, SCOPE, WAVE, checked, need, pin, read, seal

DAILY = 'other39-daily6.59.2023'
DAILY_EVENT = 'OTHER39_DAILY6_REAL_BUCKETYEAR_ACCEPTED_V1'
DAILY_AXIS = 'OTHER39_daily6_formal_axis_current'
FISCAL_AXIS = 'FISCAL162_formal_axis_current'


def names(event, scope):
    return event.get('task_id') == scope or scope in (event.get('slots') or [])


def clean_copy(original, baseline, record, destination):
    ledger = original.L
    ctl = destination/'ledger_copy'
    ctl.mkdir(parents=True)
    for name, data in baseline['raw'].items():
        (ctl/name).write_bytes(data)
    transaction = destination/'transaction'
    result = original.publish(ctl, [record], work=transaction)
    added_state = original.shared.snapshot(ctl)
    original_axis, daily, fiscal = original.shared.AXIS, DAILY_AXIS, FISCAL_AXIS
    a, b = (json.loads(s['raw'][ledger.PROGRESS]) for s in (baseline, added_state))
    need({n:v for n,v in a.items() if n != original_axis} == {n:v for n,v in b.items() if n != original_axis}
         and added_state['raw'][ledger.INDEX] == baseline['raw'][ledger.INDEX], 'OTHER_AXES_CHANGED')
    prefix = baseline['raw'][ledger.EVENTS]
    need(added_state['raw'][ledger.EVENTS].startswith(prefix), 'ORIGINAL_EVENT_PREFIX_CHANGED')
    row, = map(json.loads, added_state['raw'][ledger.EVENTS][len(prefix):].splitlines())
    need(row['event'] == original.EVENT and row['slots'] == [SCOPE] and row['evidence'] == record
         and result['added'] == [SCOPE] and result['recovered'] == [], 'EXACTLY_ONE_FRESH_ANNUAL_EVENT_REQUIRED')
    old, new = a[original_axis], b[original_axis]
    need((new['accepted_keys'] - old['accepted_keys'], new['accepted_bucket_years'] - old['accepted_bucket_years'])
         == (KEYS, 1), 'MONTH_TOTAL_INCREMENT')
    repeat = original.publish(ctl, [record], work=transaction)
    need(not repeat['added'] and not repeat['recovered'] and original.shared.snapshot(ctl) == added_state,
         'REPLAY_CHANGED_COPIED_LEDGER')
    return {'result': result, 'repeat_added': repeat['added'], 'added_event': row,
            'daily_axis': b[daily], 'fiscal': {'months': len(b[fiscal]['accepted_periods']), 'keys': b[fiscal]['accepted_keys']},
            'prior_event_bytes': len(prefix), 'prior_event_sha256': sha256(prefix).hexdigest(),
            'all_other_axes_preserved': True, 'settled_copies': {n: pin(ctl/n) for n in ledger.NAMES}}


def monthly_event(original, ledger_event, record):
    need(ledger_event['event'] == original.EVENT and ledger_event['slots'] == [SCOPE]
         and ledger_event['evidence'] == record, 'OFFICIAL_MONTH_CANDIDATE_MISMATCH')


def post_readback(original, base, live, record):
    ledger = original.L
    prefix = base['raw'][ledger.EVENTS]
    now = live['raw']
    need(now[ledger.EVENTS].startswith(prefix), 'REBASED_EVENT_PREFIX_CHANGED')
    tail = list(map(json.loads, now[ledger.EVENTS][len(prefix):].splitlines()))
    event, = [e for e in tail if names(e, SCOPE)]
    monthly_event(original, event, record)
    before, after = (json.loads(s['raw'][ledger.PROGRESS]) for s in (base, live))
    axis = original.shared.AXIS
    need((after[axis]['accepted_bucket_years'], after[axis]['accepted_keys']) ==
         (before[axis]['accepted_bucket_years']+1, before[axis]['accepted_keys']+KEYS)
         and after[axis]['latest_receipt'] == record['receipt']['path'], 'OFFICIAL_MONTH_TOTALS')
    eligible, _ = original.changes(original.shared.CTL, live, [record])
    need(not eligible, 'OFFICIAL_REPLAY_HAS_UNEXPECTED_ADD')
    return {'event': event, 'matching_events': 1, 'eligible_on_repeat': eligible,
            'monthly_axis': after[axis], 'sha256_by_filename': digests(now),
            'additional_events_after_fiscal110': [e.get('task_id') or e.get('slots') for e in tail if e != event]}


def main():
    usage = ('verify_rebase.py clean | verify_rebase.py after-daily <main formal receipt> <new subdirectory>'
             ' | verify_rebase.py post-readback')
    need(sys.argv[1:] == ['clean'] or len(sys.argv) == 4 and sys.argv[1] == 'after-daily'
         or sys.argv[1:] == ['post-readback'], usage)
    sys.addaudithook(guard)
    original = writer()
    shared, ledger = original.shared, original.L
    exact = shared.snapshot(HERE/'baseline_exact')
    need(digests(exact['raw']) == read(HERE/'BASELINE_PIN.json')['sha256_by_filename'], 'FISCAL110_SNAPSHOT_DRIFT')
    record_ref = read(HERE/'INDEPENDENT_READBACK.json')['candidate']
    record = read(checked(record_ref))
    if sys.argv[1] == 'post-readback':
        live = shared.snapshot(shared.CTL)
        result = post_readback(original, exact, live, record)
        need(shared.snapshot(shared.CTL) == live, 'LIVE_THREE_BOOKS_MOVED_RETRY')
        print(json.dumps(result, ensure_ascii=False))
        return
    if sys.argv[1] == 'clean':
        source = shared.snapshot(shared.CTL)
        result = clean_copy(original, exact, record, HERE/'fiscal110_clean')
        print(seal(HERE/'FISCAL110_CLEAN.json', {
            'status': 'PASS_FRESH_AND_REPEAT_ORIGINAL_TRANSACTION_ON_COPY', 'candidate': record_ref,
            'source_stable_while_reading': shared.snapshot(shared.CTL) == source,
            'formal_write': False, 'rehearsal': result,
        }))
        return

    main_receipt = Path(sys.argv[2]).resolve()
    need(main_receipt.is_relative_to(WAVE.parent.parent.parent) and not main_receipt.is_relative_to(HERE),
         'DAILY_MAIN_RECEIPT_PATH')
    confirmation_ref = pin(main_receipt)
    main_readback = read(checked(confirmation_ref))
    confirmation = main_readback['first']
    repeated = main_readback['actual_repeat']
    need(main_readback['status'] == confirmation['status'] == 'PASS_DAILY_59_2023_FORMAL'
         and main_readback['scope'] == DAILY and main_readback['unique_formal_events'] == 1
         and main_readback['repeat_added'] == 0 and confirmation['added'] == [DAILY]
         and repeated['added'] == repeated['repeat_added'] == []
         and repeated['before'] == repeated['after'] == confirmation['after']
         and confirmation['candidate'] == repeated['candidate'] == main_readback['candidate']
         and repeated['event'] == confirmation['event'],
         'DAILY59_FORMAL_WRITER_CONFIRMATION_REQUIRED')
    destination = (HERE/sys.argv[3]).resolve()
    need(destination.parent == HERE and not destination.exists(), 'NEW_PRIVATE_OUTPUT_DIR_REQUIRED')

    live = shared.snapshot(shared.CTL)
    prefix = exact['raw'][ledger.EVENTS]
    live_events = live['raw'][ledger.EVENTS]
    need(live_events.startswith(prefix), 'FISCAL110_EVENT_PREFIX_CHANGED')
    tail = live_events[len(prefix):].splitlines(keepends=True)
    events = list(map(json.loads, tail))
    daily, = [e for e in events if names(e, DAILY)]
    need(daily['event'] == DAILY_EVENT and daily['task_id'] == DAILY and daily['slots'] == [DAILY]
         and (daily['keys'], daily['samples']) == (67452, 72) and daily['effects'] is False
         and daily == confirmation['event'] and daily['evidence'] == confirmation['candidate'],
         'ACTUAL_DAILY59_EVENT_NOT_BOUND_TO_MAIN_RECEIPT')
    checked(daily['evidence'])
    early, current = (json.loads(s['raw'][ledger.PROGRESS]) for s in (exact, live))
    need(current[DAILY_AXIS] == confirmation['progress'] and
         (current[DAILY_AXIS]['accepted_bucket_years'], current[DAILY_AXIS]['accepted_keys']) ==
         (1 + early[DAILY_AXIS]['accepted_bucket_years'], daily['keys'] + early[DAILY_AXIS]['accepted_keys']),
         'DAILY59_EXACT_ROLLUP')
    existing = [e for e in events if names(e, SCOPE)]
    official_month = post_readback(original, exact, live, record) if existing else None
    monthly_confirmation_ref = None
    if official_month:
        monthly_confirmation_ref = pin(HERE/'MODERATOR_FORMAL_ACCEPTANCE.json')
        monthly_confirmation = read(checked(monthly_confirmation_ref))
        need(monthly_confirmation['status'] == 'PASS_MONTH61_36_2016_OFFICIAL'
             and monthly_confirmation['actual_evidence'] == record_ref
             and monthly_confirmation['unique_formal_events'] == 1
             and not monthly_confirmation['repeat_added']
             and monthly_confirmation['before'] == digests(exact['raw'])
             and monthly_confirmation['after'] == confirmation['before']['files']
             and datetime.fromisoformat(official_month['event']['at']) < datetime.fromisoformat(daily['at']),
             'MAIN_MONTH_RECEIPT_MUST_PRECEDE_ACTUAL_DAILY59')
    need(confirmation['other_axes_and_fiscal_index_unchanged']
         and confirmation['after']['files'] == digests(live['raw']), 'DAILY59_LATEST_FORMAL_THREE_BOOKS_DRIFT')
    need(shared.snapshot(shared.CTL) == live, 'LIVE_THREE_BOOKS_MOVED_RETRY')
    destination.mkdir()
    copies = destination/'baseline'
    copies.mkdir()
    for name, data in live['raw'].items():
        (copies/name).write_bytes(data)
    need(shared.snapshot(copies) == live, 'PRIVATE_REBASE_COPY_DRIFT')
    axes = sorted(n for n in early.keys() | current.keys() if early.get(n) != current.get(n))
    baseline = live
    direct_repeats = None
    if official_month:
        # Live order is authoritative. For a new-add rehearsal only, remove this one
        # existing month event from a private view and reset that one progress axis.
        need(len([e for e in events if e['event'] == original.EVENT]) == 1, 'ANOTHER_MONTH_POSTED_SINCE_CAPTURE')
        replay_copy = destination/'latest_replay'
        replay_copy.mkdir()
        for name, data in live['raw'].items():
            (replay_copy/name).write_bytes(data)
        direct_repeats = original.publish(replay_copy, [record], work=destination/'latest_replay_tx')
        need(not direct_repeats['added'] and not direct_repeats['recovered']
             and shared.snapshot(replay_copy) == live, 'LATEST_COPY_REPLAY_CHANGED_BOOKS')
        reconstructed = prefix + b''.join(line for line, event in zip(tail, events) if not names(event, SCOPE))
        progress = ledger.wire(current | {shared.AXIS: early[shared.AXIS]})
        baseline = {'raw': live['raw'] | {ledger.EVENTS: reconstructed, ledger.PROGRESS: progress}}
        counterfactual = destination/'month_removed_copy'
        counterfactual.mkdir()
        for name, data in baseline['raw'].items():
            (counterfactual/name).write_bytes(data)
        need(shared.snapshot(counterfactual) == baseline, 'COUNTERFACTUAL_COPY_DRIFT')
    planned, proposal = original.changes(shared.CTL, baseline, [record])
    need(planned == [SCOPE] and proposal[ledger.INDEX] == live['raw'][ledger.INDEX]
         and proposal[ledger.EVENTS].startswith(baseline['raw'][ledger.EVENTS]), 'REBASED_ORIGINAL_READ_ONLY_PLAN')

    controls_before = original_03_controls()
    direct = clean_copy(original, baseline, record, destination/'clean')
    recoveries = {case: exercise(original, baseline, record, destination/case)
                  for case in ('before_events', 'after_events')}
    paired_event_line, = [line for line, event in zip(tail, events) if event == daily]
    for related in [direct, *recoveries.values()]:
        copied_events = checked(related['settled_copies'][ledger.EVENTS]).read_bytes()
        need(copied_events.startswith(baseline['raw'][ledger.EVENTS]) and copied_events.count(paired_event_line) == 1,
             'OFFICIAL_DAILY59_EVENT_BYTES_NOT_PRESERVED')
    need(original_03_controls() == controls_before, 'ORIGINAL_03_CONTROL_CHANGED_DURING_PRIVATE_REBASE')
    need(shared.snapshot(shared.CTL) == live, 'LIVE_THREE_BOOKS_MOVED_RETRY')
    print(seal(destination/'DAILY59_REBASE_READBACK.json', {
        'status': 'PASS_REAL_DAILY59_MAIN_RECEIPT_AND_FRESH_COPY_REBASE',
        'candidate': record_ref, 'daily59_receipt': confirmation_ref, 'actual_appended_daily59_event': daily,
        'actual_appended_daily59_event_line_sha256': sha256(paired_event_line).hexdigest(),
        'live_three_books': {n: pin(copies/n) for n in ledger.NAMES}, 'live_three_books_sha256': digests(live['raw']),
        'changed_progress_axes_since_fiscal110': axes, 'unchanged_prior_event_prefix': True,
        'actual_official_append_order': [e.get('task_id') or e.get('slots') for e in events],
        'official_month_readback': official_month, 'main_month_receipt': monthly_confirmation_ref,
        'latest_exact_copy_replay': direct_repeats,
        'clean_add_on_counterfactual_copy': bool(official_month), 'copy_rehearsal_baseline_sha256': digests(baseline['raw']),
        'formal_eligible': [] if official_month else planned, 'rehearsal_eligible': planned,
        'daily_axis_after_projected_month': direct['daily_axis'],
        'fiscal_after_projected_month': direct['fiscal'], 'fresh_copy': direct, 'recovery_copies': recoveries,
        'original_03_source_and_control_pins': controls_before, 'formal_write': False,
    }))


if __name__ == '__main__':
    main()
