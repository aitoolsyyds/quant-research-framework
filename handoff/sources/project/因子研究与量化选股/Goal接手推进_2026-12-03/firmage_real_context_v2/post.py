from pathlib import Path
from types import FunctionType
import importlib.util
import hashlib
import json

HERE = Path(__file__).resolve().parent
PIPE = HERE.parent.parent / '本地自动流水线_2026-12-03'
source = PIPE / 'validation/month61_annual_posting_v2/post.py'
assert hashlib.sha256(source.read_bytes()).hexdigest() == 'cbe05d4b7e7f283f8e15074fd4aee14cf1a57a59d56e621f0bef4016cd96637f'
spec = importlib.util.spec_from_file_location('_firmage_shared_transaction', source)
m = importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)
S, L = m.shared, m.L
AXIS = 'OTHER39_FirmAge_formal_axis_current'
EVENT = 'OTHER39_FIRMAGE_CANONICAL_FULL192_MONTH_ACCEPTED_V2'
TASK = 'other39-firmage.full2010-2025.own_prefix_context_v2'

def pin(path):
    raw = path.read_bytes()
    return dict(path=str(path), bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest())

def main():
    path = HERE / 'ROOT_ACCEPTANCE.json'
    record = json.loads(path.read_bytes())
    evidence = pin(path)
    assert record['months'] == 192 and record['keys'] == 489677 and record['samples'] == 2304
    assert record['finite_independent_cases'] == 1525 and record['null_independent_cases'] == 779
    assert record['states'] == {'FINITE': 328906, 'SOURCE_NULL': 160771}
    for ref in record['native'] + record['partitions']:
        assert pin(Path(ref['path'])) == ref
    def changes(ctl, state, records):
        progress = json.loads(state['raw'][L.PROGRESS])
        events = [json.loads(line) for line in state['raw'][L.EVENTS].splitlines()]
        prior = [e for e in events if e.get('event') == EVENT and e.get('task_id') == TASK]
        if prior:
            assert len(prior) == 1 and prior[0]['evidence'] == evidence
            return [], {}
        assert AXIS not in progress, 'UNRECONCILED_FIRMAGE_AXIS'
        progress[AXIS] = dict(accepted_keys=489677, planned_keys=489677, percent=100.0,
            accepted_months=192, planned_months=192, accepted_buckets=64, planned_buckets=64,
            source=record['source_id'], source_version=record['source_version'],
            project_version=record['project_version'], context_version=record['context_version'],
            states=record['states'], reasons=record['reasons'], prespecified_independent_cases=2304,
            finite_arithmetic_sample_cases=1525, null_sample_cases=779,
            independent_input_month_counts=857207, reused_202012_keys=2590,
            unit='OBSERVED_MONTH_COUNT', receipt=str(path), all_keys_independent_arithmetic=False,
            scope='2010-2025 canonical native observed-month age with censor exclusion;own eligibility and complete own prefix;not IPO/issuer age,strictPIT or efficacy', effects=False)
        milestone = progress['milestones']['formal_study_production']
        versions = milestone.setdefault('accepted_full_historical_project_versions', {})
        assert record['source_id'] not in versions
        versions[record['source_id']] = record['project_version']
        milestone['accepted_sources'] = len(versions)
        milestone['definition'] = ('Full historical production is in progress; accepted project versions are explicit. '
            'Consult branch axes including BetaTailRisk,FirmAge,History2state and partial numeric branches. '
            'Mixed scopes must not be summed or averaged; no efficacy acceptance.')
        event = dict(event=EVENT, at=L.now(), task_id=TASK,
            slots=[f'{year}{month:02d}' for year in range(2010,2026) for month in range(1,13)],
            keys=489677, samples=2304, finite_arithmetic_samples=1525,
            source=record['source_id'], project_version=record['project_version'],
            context_version=record['context_version'], evidence=evidence,
            efficacy_authorized=False, effects=False)
        after = state['raw'] | {L.PROGRESS:L.wire(progress),
            L.EVENTS:state['raw'][L.EVENTS] + (json.dumps(event,ensure_ascii=False,sort_keys=True)+'\n').encode()}
        assert after[L.INDEX] == state['raw'][L.INDEX]
        return [TASK], after
    with L.writer(S.WORK):
        L.recover(S.CTL, S.WORK)
        before = S.snapshot(S.CTL)
        added, after = changes(S.CTL, before, [])
        if added:
            assert changes(S.CTL, {'raw':after}, []) == ([], {})
        commit = FunctionType(L.commit.__code__, L.commit.__globals__ | {'changes':changes})
        posted = commit(S.CTL, S.WORK, before, [], before_replace=lambda _:None)
        final = S.snapshot(S.CTL)
        assert final['raw'][L.INDEX] == before['raw'][L.INDEX]
        progress = json.loads(final['raw'][L.PROGRESS])
        metric = progress[AXIS]
        assert metric['accepted_keys'] == 489677
    (HERE / 'POSTED.json').write_text(json.dumps(dict(added=posted, progress=metric,
        fiscal_index_unchanged=True, accepted_full_history_project_sources=
        progress['milestones']['formal_study_production']['accepted_sources'],
        efficacy_authorized=False, effects=False),ensure_ascii=False,indent=2)+'\n')
    print(json.dumps(dict(added=posted,keys=489677,percent=100,finite=328906,source_null=160771,
        accepted_full_history_project_sources=progress['milestones']['formal_study_production']['accepted_sources'])))

if __name__ == '__main__':
    main()
