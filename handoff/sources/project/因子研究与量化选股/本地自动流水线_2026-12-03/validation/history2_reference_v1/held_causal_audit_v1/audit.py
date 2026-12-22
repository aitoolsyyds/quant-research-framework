"""Summarize the frozen expected rows and control metadata without reopening shared facts."""
import hashlib
import json
from collections import Counter
from pathlib import Path

HERE = Path(__file__).resolve().parent
PIPE = HERE.parents[2]
ROOT = PIPE.parent
ATTEMPT = HERE.parent / 'serialization_repair_v3/actual_201001_retry'
SHARED = PIPE / 'history2_shared_201001_v1/shared'
RULES = ROOT / '中控/新中控接手_2026-12-01/正式样本计算共用规则_v1.json'
ledger = []


def read(path, pin=None):
    data = path.read_bytes()
    sha = hashlib.sha256(data).hexdigest()
    if isinstance(pin, dict) and (str(path), len(data), sha) != (pin['path'], pin['bytes'], pin['sha256']):
        raise ValueError(f'Frozen member mismatch: {path}')
    if isinstance(pin, str) and sha != pin:
        raise ValueError(f'Frozen SHA mismatch: {path}')
    ledger.append({'path': str(path), 'bytes': len(data), 'sha256': sha})
    return json.loads(data), sha


def write(name, data):
    with (HERE / name).open('x', encoding='utf-8') as out:
        json.dump(data, out, ensure_ascii=False, indent=2, sort_keys=True)
        out.write('\n')


def key(row):
    return tuple(row[k] for k in ('source_id', 'period_id', 'security_id'))


def main():
    ready, _ = read(ATTEMPT / 'EXPECTED_READY.json', '178e8b6ac520bcba43c7ba167b67dfb5b2bf2162152794e2fe45d93e048f3d30')
    strict, _ = read(ATTEMPT / 'strict_expected_rows.json', ready['strict_rows'])
    diagnostic, _ = read(ATTEMPT / 'diagnostic_conditional_not_adopted.json', ready['conditional_diagnostic_not_adopted'])
    census, _ = read(ATTEMPT / 'reference_census.json', ready['full_reference_census'])
    shared_ready, _ = read(SHARED / 'READY.json')
    index, _ = read(SHARED / 'node_index.json', shared_ready['node_index'])
    manifest, _ = read(SHARED / 'manifest.json', shared_ready['manifest'])
    part_index, _ = read(SHARED / 'part_index.json', shared_ready['part_index'])
    rules, _ = read(RULES)
    assert len(index['nodes']) == 18 and len(index['output_ids']) * len(index['sources']) == 5190
    comparator = {key(row): row for row in diagnostic}
    assert len(strict) == len(diagnostic) == len(comparator) == 48
    assert {key(r) for r in strict} == comparator.keys()
    assert all(r['value_status'] == 'HELD' and r['expected'] is None for r in strict)
    targets = Counter(r['cohort'] for r in strict if 'cohort' in r)
    rows, nodes = [], []
    for row in strict:
        reason = row['reason']
        companion = comparator[key(row)]
        if reason == 'HELD_UNPROVED_ARY_HISTORY':
            bucket = '2_COVERAGE_PROOF_NOT_SUPPLIED'
            deps = ['HISTORY:201001']
        elif reason == 'HELD_UNKNOWN_RANK_DISTRIBUTION':
            bucket = 'POOL_BLOCKER_NOT_APPORTIONABLE'
            deps = [link['rank'] for link in row['own_nodes']]
        elif reason == 'HELD_UNKNOWN_RD_COHORT':
            bucket = 'POOL_BLOCKER_NOT_APPORTIONABLE'
            deps = [row['cohort']]
        else:
            raise ValueError(reason)
        rows.append(dict(source_id=key(row)[0], period_id=key(row)[1], security_id=key(row)[2],
                         strict_reason=reason, cause_bucket=bucket, nodes=deps,
                         diagnostic_status=companion['value_status'], diagnostic_reason=companion['reason']))
    for label, node in sorted(census.items()):
        name, purpose = label.split()
        manifest_node = index['nodes'][name]
        assert node['asof'] == manifest_node['node']['asof_at']
        assert node['own_qualification'] == manifest_node['census']
        assert sum(node['financial_states'].values()) == node['own_qualification']['ELIGIBLE']
        assert sum(node['own_qualification'].values()) == 21052
        result = dict(node=name, purpose=purpose, asof=node['asof'], financial_states=node['financial_states'],
                      qualification=node['own_qualification'], prepared_fields=manifest_node['necessary_numeric_fields'])
        if purpose == 'rank':
            edges = [edge for edge in manifest_node['uses'] if edge['use'] == 'HISTORICAL_RANK']
            assert len(edges) == 1
            lag = edges[0]['lag_node']
            result.update(lag_node=lag, lag_asof=index['nodes'][lag]['node']['asof_at'], sample_outputs_affected=24,
                          minimum_missing_evidence='Enumerate HELD peer identities and the missing current or lag revenueusd field/carrier proof on their respective cutoffs.')
        else:
            result.update(strict_node_error=node['strict_error'], sample_outputs_affected=targets[name],
                          minimum_missing_evidence='Enumerate missing peer ARY membership proof or current cohort carrier validity at this cutoff. Preserve native revenue and rnd roles, and distinguish the inherited full-row structural check from ratio inputs.')
        nodes.append(result)
    assert Counter(r['strict_reason'] for r in rows) == {
        'HELD_UNPROVED_ARY_HISTORY': 2, 'HELD_UNKNOWN_RANK_DISTRIBUTION': 24, 'HELD_UNKNOWN_RD_COHORT': 22,
    }
    hist = [n for n in nodes if n['purpose'] == 'rank']
    report = dict(
        period='201001', target_keys=5190, full_scope_unchanged=True,
        strict_sample_keys=48, held=48, strict_finite_checks=0,
        categories=dict(
            proven_source_or_timing_only=0, missing_target_coverage_proof=2,
            proven_new_stricter_gate_or_mapping_causing_these_rows=0, underlying_peer_causes_unapportioned=46,
        ),
        rank_held_peer_node_occurrences=sum(n['financial_states']['HELD'] for n in hist),
        diagnostic_not_adopted=dict(Counter(row['value_status'] for row in diagnostic)),
        remaining_full_period_nodes=shared_ready['remaining_full_period_nodes'],
        absence_policy=part_index['no_candidate_means'],
        preparation_field_selection_finalized=manifest['all_field_selections_finalized'],
        shared_value_opens=0, raw_financial_opens=0, factor_calls=0, effects=False,
        applied_rules=[entry for value in rules.values() if isinstance(value, list)
                       for entry in value if isinstance(entry, dict) and entry.get('id') in ('C04', 'C05', 'C07')],
        rows=rows, nodes=nodes, metadata_and_saved_result_reads=ledger,
    )
    assert len(report['applied_rules']) == 3 and len(nodes) == 17
    write('audit.json', report)
    print(json.dumps({k: report[k] for k in ('categories', 'held', 'diagnostic_not_adopted',
                                           'rank_held_peer_node_occurrences', 'shared_value_opens')}, ensure_ascii=False))


if __name__ == '__main__':
    main()
