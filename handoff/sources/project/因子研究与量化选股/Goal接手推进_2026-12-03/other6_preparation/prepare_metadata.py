"""Metadata-only six-definition scope and proposed prespecified sample plan."""
from pathlib import Path
from hashlib import sha256
import json
import datetime

HERE = Path(__file__).resolve().parent
BASE = HERE.parents[1]
PIPE = BASE / '本地自动流水线_2026-12-03'
NUM = BASE / '研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
PRODUCTION = PIPE / 'other39_production'


def pin(path):
    data = path.read_bytes()
    return dict(path=str(path), bytes=len(data), sha256=sha256(data).hexdigest())


def document(ref):
    path = Path(ref['path'])
    assert pin(path) == ref, 'PIN_DRIFT:' + str(path)
    return json.loads(path.read_bytes())


def save(name, value):
    path = HERE / name
    with path.open('x') as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2)
        stream.write('\n')
    return pin(path)


def main():
    first_ref = pin(PRODUCTION / 'FIRST_BUCKET_PLAN.json')
    first = document(first_ref)
    annual_ref = pin(PIPE / 'technical_adapter/price265_full_native_adapter_v1/ANNUAL_PLAN.json')
    annual = document(annual_ref)
    targets_ref = annual['base_scope']['targets']
    targets = document(targets_ref)
    assert (targets['bucket'], targets['year'], targets['days'], targets['bucket_counts']['ELIGIBLE']) == (44, '2010', 252, 10152)
    assert targets['qualification_pin'] == first['qual_npz'] and targets['qualification_index'] == first['qual_index']
    coordinates = sorted((day, int(native)) for native, days in targets['targets'].items() for day in days)
    assert len(coordinates) == len(set(coordinates)) == 10152
    assert len(targets['targets']) == targets['eligible_natives'] == 44
    assert all(native % 64 == 44 for _, native in coordinates)
    all_keys = sorted([day, native, spec['source_id'], 'raw'] for day, native in coordinates for spec in first['sources'])
    key_sha = sha256(('\n'.join(json.dumps(k, ensure_ascii=False, separators=(',', ':')) for k in all_keys)+'\n').encode()).hexdigest()
    specs_ref = first['source_bindings']['c36']
    source_specs = {r['source_id']: r for r in document(specs_ref)}
    selected_specs = []
    sources = []
    for spec in first['sources']:
        sid = spec['source_id']
        source_spec = source_specs[sid]
        document(spec['operator']) if Path(spec['operator']['path']).suffix == '.json' else None
        assert pin(Path(spec['operator']['path'])) == spec['operator']
        calls = []
        def walk(node):
            if isinstance(node, dict):
                if node.get('kind') == 'call': calls.append(node['name'])
                for value in node.values(): walk(value)
            elif isinstance(node, list):
                for value in node: walk(value)
        walk(source_spec['exact_formula']['expression_tree'])
        assert 'rank' not in calls, 'DAILY6_MUST_NOT_REFERENCE_OTHER_SECURITIES'
        selected_specs.append(source_spec)
        oracle = NUM / ('C_Formulaic历史价格变化率八项_v6/oracle.py' if sid.endswith(':035') else 'C_Formulaic五项时序计算_v3/oracle.py')
        sources.append(dict(spec, independent_oracle=pin(oracle), independent_entry='SourceASTOracle.compute(specs, endpoint)',
                            source_AST=source_spec['exact_formula']['expression_tree'], cross_sectional_reference_required=False))
    exact_specs_ref = save('SIX_FROZEN_SOURCE_SPECS.json', selected_specs)
    samples = []
    for spec in first['sources']:
        sid = spec['source_id']
        digest = lambda coordinate: sha256(json.dumps([*coordinate, sid, 'raw'], separators=(',', ':')).encode()).hexdigest()
        chosen = {coordinates[0], coordinates[-1]}
        for quarter in range(4):
            eligible = [c for c in coordinates if (int(c[0][5:7])-1)//3 == quarter and c not in chosen]
            chosen.update(sorted(eligible, key=digest)[:2])
        chosen.update(sorted((c for c in coordinates if c not in chosen), key=digest)[:12-len(chosen)])
        assert len(chosen) == 12
        samples.extend(dict(key=[day, native, sid, 'raw'], window_sessions=spec['window'], fields=spec['fields'],
                            values_read=False, expected_value=None, expected_state='NOT_COMPUTED')
                       for day, native in sorted(chosen))
    sample_ref = save('PRESPECIFIED_SAMPLE_PLAN.json', dict(status='PROPOSED_72_KEYS_FIXED_BEFORE_ANY_REAL_SAMPLE_PAYLOAD',
        method='Per source: global first/last target, two SHA-min targets in each quarter, fill to12 by SHA-min; no result-based resampling',
        sample_count=72, per_definition=12, origin='REAL_TARGET_COORDINATES_ONLY_NOT_VALUES', samples=samples,
        target=targets_ref, source_specs=exact_specs_ref, tolerance={'abs':1e-12,'rel':1e-12},
        finite_samples_guaranteed=False, production_results_opened=False, market_payload_opens=0,
        all_keys_independent_arithmetic=False, adoption_status='PARENT_REVIEW_REQUIRED_NOT_EXECUTION_AUTHORITY'))
    controls = [first_ref, annual_ref, targets_ref, specs_ref, *first['controls'], *first['source_bindings'].values(),
                first['qual_index'], first['native_index'], first['census']]
    unique_controls = {}
    for ref in controls:
        previous = unique_controls.setdefault(ref['path'], ref)
        assert previous == ref and pin(Path(ref['path'])) == ref
    numeric_refs = [first['qual_npz'], *first['parts']]
    stat_records = []
    for ref in numeric_refs:
        path = Path(ref['path']); stat = path.stat()
        assert path.resolve() == path and stat.st_size == ref['bytes']
        stat_records.append(dict(ref=ref, size=stat.st_size, mtime_ns=stat.st_mtime_ns, ino=stat.st_ino,
                                 payload_read=False))
    source_files = {str(path):pin(path) for path in [PRODUCTION/name for name in ['run.py','check.py','support.py','plan.py','fixture.py']]}
    for row in sources:
        for ref in [row['operator'], row['independent_oracle']]: source_files[ref['path']] = ref
    for ref in source_files.values(): assert pin(Path(ref['path'])) == ref
    plan = dict(status='DAILY6_2010_BUCKET44_METADATA_SCOPE_AND_EXISTING_ORACLE_ENTRY_PLAN_NOT_STARTED',
        at=datetime.datetime.now(datetime.timezone.utc).isoformat(), scope=first['scope'], full_keys=60912,
        eligible_security_days=10152, eligible_natives=44, full_key_list_sha256=key_sha,
        full_key_hash_encoding='sorted JSON [day,int-native,source,raw], compact separators, each trailing newline; planning fingerprint only',
        targets=targets_ref, first_bucket_plan=first_ref, source_specs=exact_specs_ref, sources=sources,
        sample_plan=sample_ref, controls=list(unique_controls.values()), code=list(source_files.values()),
        prepared_metadata=stat_records, input_budget=first['caps'], complete_runner_logical_input_bytes=first['logical_encoded_bytes'],
        existing_full_input_files=len(first['parts']), existing_candidate_frames=first['exact_candidate_frame_count'],
        independent_math_exists=True, real_input_projection_implemented=False, real_expected_ready=False,
        existing_production_entry=str(PRODUCTION/'run.py'), existing_check_entry=str(PRODUCTION/'check.py'),
        real_mode_path_constraints=['request must lie under original other39_production; output parent original outputs',
            'adoption under original CTL or controller_checks; expected_ready under original validation',
            'fixed task id other39-daily6.44.2010; fresh scheduler proof and readonly SQL checking state mandatory'],
        remaining=['independent sample projection that records per-field quality/domain/availability and original locators, without opening production outputs',
            'adapt existing independent AST oracles get() to field-specific states/clocks with dependency-use audit; do not collapse all fields into one row quality flag',
            'full structure uses original C136 axes; retain HELD/SOURCE_NULL rather than zero; only72 preregistered keys have numeric/state oracle',
            'build REAL expected_ready with original plan pin and original tolerance only after projection/oracle actual exits',
            'make narrowly scoped owned-path binding for original runner/checker or register original legal controller paths; no frozen switch edits in this preparation',
            'parent independent review, scheduler/resource admission, production/check actual native execution and formal posting'],
        formula_execution=False, market_payload_opens=0, qualification_mask_body_opens=0, production_results_opened=False,
        changes_to_existing_files=False, scheduler_started=False, formal_credit=0, efficacy_authorized=False)
    save('READY.json', plan)
    print(json.dumps(dict(status=plan['status'], full_keys=60912, samples=72, independent_math_exists=True,
                         market_payload_opens=0), ensure_ascii=False))


if __name__ == '__main__': main()
