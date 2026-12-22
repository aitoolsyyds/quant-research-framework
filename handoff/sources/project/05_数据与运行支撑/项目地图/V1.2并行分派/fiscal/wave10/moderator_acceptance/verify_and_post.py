"""Independently verify and publish a scoped fiscal candidate via the original journal."""
from copy import deepcopy
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import subprocess
import sys
from types import FunctionType

OUT = Path(__file__).resolve().parent
HOME = OUT.parent
sys.path.insert(0, str(HOME))
import run_pair as pair

original = pair.collector()
import fiscal_recovery_201710 as adapter

target, ledger = original.T, original.L
rehearsal = target.doc(HOME / 'ADOPTION_REHEARSAL.json')
for name in ('original_ledger', 'adapter', 'proof', 'adoption_binding', 'patched_collector'):
    reference = rehearsal[name]
    assert target.pin(Path(reference['path'])) == reference, name
context, _ = target.lc.load()
base = context['base']
record = adapter.candidate(target, base, rehearsal['adoption_binding'])
assert record == target.doc(HOME / 'CANDIDATE_RECORD.json')
changes = adapter.changes_for(target, base, record)
commit = FunctionType(ledger.commit.__code__, ledger.commit.__globals__ | {'changes': changes})
live = target.v1.evidence.CTL
work = target.v1.previous.WORK

def get_state(directory):
    return adapter.read_ledger(target, directory, base)

def verify_prior(state, orphan):
    records, pins, routes = adapter.verify_prior(target, context, state, orphan)
    assert records == state['index']['pairs']
    target.closure(record, pins)
    target.recheck(pins)
    return pins, routes

def publish(directory, journal, state, interrupted_at=None, pins=None):
    def before_replace(name):
        if pins is not None:
            target.recheck(pins)
        if name == interrupted_at:
            os._exit(86)
    return commit(directory, journal, state, [record], before_replace=before_replace)

def receipt(mode, data):
    with (OUT / (mode + '.json')).open('x', encoding='utf-8') as output:
        json.dump(data, output, ensure_ascii=False, indent=2)
        output.write('\n')
    assert target.doc(OUT / (mode + '.json')) == data

if sys.argv[1] == 'interrupt':
    ctl, journal = map(Path, sys.argv[2:4])
    with ledger.writer(journal):
        publish(ctl, journal, get_state(ctl), sys.argv[4])
    raise AssertionError('interruption point missed')

orphan = target.N['verify_recovery'](base)
if sys.argv[1] == 'review':
    with ledger.writer(work):
        source = get_state(live)
    pins, before_routes = verify_prior(source, orphan)
    assert adapter.TASK not in source['index']['pairs']
    outcomes = []
    for label, boundary in [('event', ledger.EVENTS), ('progress', ledger.PROGRESS)]:
        directory = OUT / label
        directory.mkdir()
        ctl, journal = directory / 'control', directory / 'journal'
        ctl.mkdir()
        for name, body in source['raw'].items():
            ledger.durable(ctl / name, body)
        crash = subprocess.run([sys.executable, '-B', __file__, 'interrupt',
                                str(ctl), str(journal), boundary], check=False)
        assert crash.returncode == 86
        active = target.doc(journal / 'active.json')
        assert active['tasks'] == [adapter.TASK]
        expected = active['before'] | {name: active['after'][name]
            for name in ledger.NAMES[:ledger.NAMES.index(boundary)]}
        assert {name: ledger.sha(ledger.read(ctl / name)) for name in ledger.NAMES} == expected
        with ledger.writer(journal):
            assert ledger.recover(ctl, journal) == [adapter.TASK]
            final = get_state(ctl)
            original.compare(source, final['raw'], [adapter.TASK], [record])
            assert publish(ctl, journal, final) == []
        assert (len(final['official']), sum(final['official'].values())) == (96, 36960300)
        _, routes = verify_prior(final, orphan)
        assert routes == before_routes | {adapter.TASK: adapter.ROUTE}
        outcomes.append({'before_writing': boundary, 'native_interruption_exit': crash.returncode,
                         'recovered': [adapter.TASK], 'repeat_added': 0})
    review = {'status': 'PASS_INDEPENDENT_EXISTING_JOURNAL_NATIVE_CRASH_REPLAY',
              'task': adapter.TASK, 'pin_count': len(pins), 'native_crash_checks': outcomes,
              'baseline_index': target.pin(live / ledger.INDEX),
              'proof': rehearsal['proof']}
    receipt('independent_review', review)
    print(json.dumps(review, ensure_ascii=False))
elif sys.argv[1] == 'formal':
    review = target.doc(OUT / 'independent_review.json')
    assert review['task'] == adapter.TASK and len(review['native_crash_checks']) == 2
    with ledger.writer(work):
        if (work / 'active.json').exists():
            journal_data = target.doc(work / 'active.json')
            assert journal_data['tasks'] == [adapter.TASK], 'unrelated existing journal'
            ledger.recover(live, work)
        source = get_state(live)
        pins, before_routes = verify_prior(source, orphan)
        if adapter.TASK not in source['index']['pairs']:
            assert target.pin(live / ledger.INDEX) == review['baseline_index']
        added = publish(live, work, source, pins=pins)
        final = get_state(live)
        if added:
            original.compare(source, final['raw'], [adapter.TASK], [record])
        assert final['index']['pairs'][adapter.TASK] == record
        assert publish(live, work, final) == []
        assert (len(final['official']), sum(final['official'].values())) == (96, 36960300)
        assert not (work / 'active.json').exists()
        _, routes = verify_prior(final, orphan)
        assert routes == before_routes | {adapter.TASK: adapter.ROUTE}
        result = {'status': 'PASS_FISCAL_201710_201711_OFFICIAL',
                  'at': datetime.now(timezone.utc).isoformat(), 'task': adapter.TASK,
                  'added': added, 'keys_this_pair': adapter.KEYS, 'samples_this_pair': 5832,
                  'official_months': len(final['official']),
                  'official_keys': sum(final['official'].values()), 'repeat_added': 0,
                  'formal_index': target.pin(live / ledger.INDEX),
                  'independent_review': target.pin(OUT / 'independent_review.json'),
                  'strict_publication_pit_verified': False, 'all_keys_independent_arithmetic': False}
    receipt('FORMAL_ACCEPTANCE', result)
    print(json.dumps(result, ensure_ascii=False))
else:
    raise ValueError('expected review or formal')
