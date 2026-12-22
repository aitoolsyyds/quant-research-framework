from pathlib import Path
from types import FunctionType
import json, hashlib, importlib.util
HERE = Path(__file__).resolve().parent
PIPE = HERE.parents[1] / '本地自动流水线_2026-12-03'
spec = importlib.util.spec_from_file_location('_shared', PIPE / 'validation/month61_annual_posting_v2/post.py')
m = importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)
S = m.shared
L = m.L
TASK = 'other39-daily6.27.2025'
AXIS = 'OTHER39_daily6_formal_axis_current'
EVENT = 'OTHER39_DAILY6_REAL_BUCKETYEAR_ACCEPTED_V1'

def pin(p):
    b = p.read_bytes()
    return dict(path=str(p), bytes=len(b), sha256=hashlib.sha256(b).hexdigest())

def verify(r):
    p = Path(r['path'])
    assert pin(p) == r
    return json.loads(p.read_bytes())

def main():
    attempt = HERE / 'state/attempts' / TASK
    receipt_path = attempt / 'check-001/receipt.json'
    receipt = json.loads(receipt_path.read_bytes())
    assert receipt['status'] == 'passed' and receipt['task_id'] == TASK and receipt['complete'] and (not receipt['efficacy_authorized'])
    counts = receipt['observed']['counts']
    assert counts['structure'] == dict(checked=72546, differences=0, expected=72546, mode='full')
    assert counts['numeric'] == dict(checked=84, differences=0, expected=84, mode='prespecified_sample')
    for ref in receipt['observed']['pins']:
        verify_bytes(ref)
    native = {}
    for phase in ['compute', 'check']:
        p = attempt / (phase + '-001') / 'exit.json'
        e = json.loads(p.read_bytes())
        assert e['native_exit'] == e['supervisor_exit'] == 0 and e['reason'] is None
        native[phase] = pin(p)
    ready = json.loads((HERE / 'outputs/real_first/RESULT_READY.json').read_bytes())
    assert sum((x['keys'] for x in ready['partitions'])) == 72546
    for part in ready['partitions']:
        verify_bytes(part['pin'])
    record = dict(status='ROOT_DAILY6_BUCKETYEAR_STRUCTURE_AND84_SAMPLES_ACCEPTED', task_id=TASK, identity=receipt['task_identity'], keys=72546, samples=84, states=receipt['observed']['states'], native=native, receipt=pin(receipt_path), full_history_complete=False, all_keys_independent_arithmetic=False, effects=False)
    rp = HERE / 'ROOT_ACCEPTANCE.json'
    wire = json.dumps(record, ensure_ascii=False, indent=2) + '\n'
    if rp.exists():
        assert rp.read_text() == wire
    else:
        rp.write_text(wire)
    evidence = pin(rp)

    def changes(ctl, state, records):
        progress = json.loads(state['raw'][L.PROGRESS])
        rows = [json.loads(x) for x in state['raw'][L.EVENTS].splitlines()]
        prior = [x for x in rows if x.get('event') == EVENT and x.get('task_id') == TASK]
        if prior:
            assert len(prior) == 1 and prior[0]['evidence'] == evidence
            return ([], {})
        metric = progress[AXIS]
        assert metric['planned_keys'] == 61582770
        metric['accepted_keys'] += 72546
        metric['accepted_bucket_years'] += 1
        metric['percent'] = 100 * metric['accepted_keys'] / metric['planned_keys']
        metric['scope'] = 'Accepted disjoint real bucket-years; full structure plus preregistered samples; not all-key arithmetic or full history'
        metric['receipt'] = str(rp)
        event = dict(event=EVENT, at=L.now(), task_id=TASK, slots=[TASK], keys=72546, samples=84, evidence=evidence, effects=False)
        after = state['raw'] | {L.PROGRESS: L.wire(progress), L.EVENTS: state['raw'][L.EVENTS] + (json.dumps(event, ensure_ascii=False, sort_keys=True) + '\n').encode()}
        assert after[L.INDEX] == state['raw'][L.INDEX]
        return ([TASK], after)
    with L.writer(S.WORK):
        L.recover(S.CTL, S.WORK)
        before = S.snapshot(S.CTL)
        added, after = changes(S.CTL, before, [])
        if added:
            assert changes(S.CTL, {'raw': after}, []) == ([], {})
        tx = FunctionType(L.commit.__code__, L.commit.__globals__ | {'changes': changes})
        posted = tx(S.CTL, S.WORK, before, [], before_replace=lambda _: None)
        final = S.snapshot(S.CTL)
        assert final['raw'][L.INDEX] == before['raw'][L.INDEX]
        metric = json.loads(final['raw'][L.PROGRESS])[AXIS]
    (HERE / 'POSTED.json').write_text(json.dumps(dict(added=posted, progress=metric, fiscal_index_unchanged=True, all_partition_pins_verified=True, effects=False), ensure_ascii=False, indent=2))
    print(json.dumps(dict(added=posted, progress=metric), ensure_ascii=False))

def verify_bytes(ref):
    assert pin(Path(ref['path'])) == ref
if __name__ == '__main__':
    main()
