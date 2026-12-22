"""Verify the independent monthly output and use the original annual posting journal."""
from datetime import datetime, timezone
import json
from pathlib import Path
import sys

OUT = Path(__file__).resolve().parent
HOME = OUT.parent
sys.path.insert(0, str(HOME))
import finish
from compatibility import rehearse, publisher

adapter = finish.recovery.adapter()
read, pin = adapter['doc'], adapter['pin']
verified, candidate = finish.evidence(adapter)
assert candidate == read(HOME / 'CANDIDATE_RECORD.json')
assert (candidate['scope'], candidate['formal_keys'], candidate['independent_samples']) == (
    'month61.43.2013', 22997, 1464)
assert verified['B_summary']['differences'] == {'sample': 0, 'structure': 0}
writer = publisher()
shared = writer.shared
s = read(HOME / 'A_SUPPLEMENT_READBACK.json')
assert (s['A_only'], s['distinct_union'], s['status']) == (488, 1952, 'PASS')
replay_receipt = OUT / 'independent_rehearsal.json'

def save(name, data):
    path = OUT / name
    with path.open('x', encoding='utf-8') as output:
        json.dump(data, output, ensure_ascii=False, indent=2)
        output.write('\n')
    assert read(path) == data

if sys.argv[1] == 'review':
    proof = rehearse(writer, [candidate], OUT)
    assert proof['original_journal_recovered'] == [candidate['scope']] and proof['replay_added'] == []
    save(replay_receipt.name, proof)
    print(replay_receipt)
elif sys.argv[1] == 'formal':
    proof = read(replay_receipt)
    assert proof['original_journal_recovered'] == [candidate['scope']] and proof['formal_write'] is False
    result = writer.publish(shared.CTL, [candidate])
    replay = writer.publish(shared.CTL, [candidate])
    assert replay['added'] == [] and replay['progress'] == result['progress']
    progress = result['progress']
    assert (progress['accepted_bucket_years'], progress['accepted_keys']) == (647, 18662889)
    with writer.L.writer(shared.WORK):
        state = shared.snapshot(shared.CTL)
        events = [json.loads(line) for line in state['raw'][writer.L.EVENTS].splitlines()]
        event, = [e for e in events if e.get('event') == writer.EVENT and e['slots'] == [candidate['scope']]]
        assert event['evidence'] == candidate
    formal = {'status': 'PASS_MONTH61_43_2013_OFFICIAL',
              'at': datetime.now(timezone.utc).isoformat(),
              'added': result['added'], 'progress': progress, 'repeat_added': 0,
              'rehearsal': pin(replay_receipt), 'candidate': pin(HOME / 'CANDIDATE_RECORD.json'),
              'A_B_union_29_2018': s['distinct_union'], 'event': event,
              'all_keys_independent_arithmetic': False, 'effects': False}
    save('FORMAL_ACCEPTANCE.json', formal)
    print(OUT / 'FORMAL_ACCEPTANCE.json')
else:
    raise ValueError('expected review or formal')
