"""Public contract checks. No D46 import, file reader, math component or REAL packet."""
from copy import deepcopy
from decimal import Decimal
from fractions import Fraction
import hashlib
import json
import sys

ALIASES = ('calculator', 'context', 'operators', 'bridge')

def canonical(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(',', ':'))

def digest(value):
    return hashlib.sha256(canonical(value).encode()).hexdigest()

def kind(spec, component):
    declared = spec['raw_kind_contract']
    return declared[component] if isinstance(declared, dict) else declared

def toy_value(number, raw_kind):
    """Explicit protocol-test answer, never a named financial formula."""
    if raw_kind == 'integer':
        return number
    if raw_kind == 'rational_exact':
        return str(Fraction(number, 8))
    if raw_kind == 'decimal80_text':
        return str(Decimal(number) / 8)
    return number / 8.0

def make_request(spec, request_id):
    return {
        'request_id': request_id,
        'source_id': spec['source_id'],
        'source_version': deepcopy(spec['source_version']),
        'effective_project_version': spec['effective_project_version'],
        'registration_route_or_variant': 'PUBLIC_STUB_ROUTE:' + spec['source_id'],
        'parameters': deepcopy(spec['parameters']),
        'component_ids': list(spec['components']),
        'security_ids_or_output_pool_id': ['SHARADAR:90001', 'SHARADAR:90002'],
        'observation_endpoint': '2020-12-31',
        'score_period': '202012',
        'signal_available_at': '2021-01-04T21:00:00+00:00',
        'purpose': 'stage6_real_numeric_validation',
        'context_manifest_id': 'PUBLIC_SYNTHETIC_PROTOCOL_ONLY',
    }

class SpyFactory:
    """Caller-supplied double: tracks preparation and actual toy-calculator calls."""
    def __init__(self, specs, value=16, state='FINITE'):
        self.specs = specs
        self.value = value
        self.state = state
        self.prepare_calls = []
        self.calculate_calls = []
        self.worker_returns = []
        self.prepared_returns = []

    def prepare(self, batch_id, context_manifest_id, scope):
        self.prepare_calls.append((batch_id, context_manifest_id))
        context = {
            'batch_id': batch_id, 'manifest': context_manifest_id,
            'reference_members': ['SHARADAR:90001', 'SHARADAR:90002', 'SHARADAR:90003'],
            'clock': '2021-01-04T21:00:00+00:00',
            'scope_hash': digest(scope), 'synthetic_values_only': True,
            'reference_proof': {'origin':'REAL','manifest_hash':'PUBLIC_BETA_PROOF_STUB','namespace_classes':16969,'months':277,'synthetic_test_only':True},
        }
        self.prepared_returns.append(deepcopy(context))
        return context

    def calculate(self, request, context):
        self.calculate_calls.append((request['request_id'], id(context)))
        spec = self.specs[request['source_id']]
        rows = []
        for native in request['security_ids_or_output_pool_id']:
            for i, component in enumerate(request['component_ids']):
                raw_kind = kind(spec, component)
                number = self.value + i + (int(native.split(':')[1]) - 90001)
                rows.append({
                    'source_id': request['source_id'], 'component_id': component,
                    'native_security_id': int(native.split(':')[1]), 'security_id': native, 'score_period': request['score_period'],
                    'parameter_hash': digest(request['parameters']),
                    'context_manifest_hash': digest(request['context_manifest_id']),
                    'raw_value': toy_value(number, raw_kind) if self.state == 'FINITE' else None,
                    'raw_kind': raw_kind, 'state': self.state, 'native_state': self.state,
                    'latest_required_input_at': context['clock'],
                    'reference_members': list(context['reference_members']),
                    'source_version': deepcopy(spec['source_version']),
                    'effective_project_version': spec['effective_project_version'],
                    'origin': 'REAL', 'evidence_origin': 'PUBLIC_STUB_NOT_REAL_DATA',
                })
        self.worker_returns.append((request['request_id'], deepcopy(rows)))
        return rows

def invoke_stub_and_check_normal(entry, requests, factory, scope, specs):
    """entry adapter maps final D46 API to (requests, context_factory, scope_manifest).
    Until bound, only the expressly labeled protocol double may be invoked.
    """
    original = deepcopy(requests)
    aliases = {name: sys.modules.get(name) for name in ALIASES}
    search_path = list(sys.path)
    try:
        features, receipt = entry(requests, context_factory=factory, scope_manifest=scope)
        assert requests == original, 'REQUEST_MUTATION'
        assert all(c['clock'] is not None for c in factory.prepared_returns), 'MISSING_REQUIRED_CLOCK_HIDDEN'
        assert all(c['reference_proof']['origin']=='REAL' for c in factory.prepared_returns if c['batch_id']=='BETA1'), 'ARTIFICIAL_BETA_PROOF_HIDDEN'
        for request_id, native_rows in factory.worker_returns:
            assert all(row['native_state'] in ['FINITE','SOURCE_NULL','HELD'] for row in native_rows), 'UNKNOWN_NATIVE_STATE_HIDDEN'
            q0 = next(q for q in requests if q['request_id'] == request_id)
            assert all(row['source_id'] == q0['source_id'] and row['source_version'] == q0['source_version'] and row['effective_project_version'] == q0['effective_project_version'] and row['origin'] == 'REAL' for row in native_rows), 'RAW_WORKER_IDENTITY_MISMATCH_HIDDEN'
        assert sys.path == search_path, 'SYS_PATH_LEAK'
        assert all(sys.modules.get(name) is aliases[name] for name in ALIASES), 'MODULE_ALIAS_LEAK'
        expected = {
            (q['source_id'], component, int(native.split(':')[1]), q['score_period'],
             digest(q['parameters']), digest(q['context_manifest_id']))
            for q in requests for component in q['component_ids']
            for native in q['security_ids_or_output_pool_id']
        }
        keys = [tuple(row[key] for key in (
            'source_id', 'component_id', 'native_security_id', 'score_period',
            'parameter_hash', 'context_manifest_hash')) for row in features]
        assert len(keys) == len(set(keys)) and set(keys) == expected, 'FULL_COMPONENT_NATIVE_KEYS'
        assert len(factory.calculate_calls) == len(requests), 'CALCULATOR_NOT_CALLED'
        assert len(factory.prepare_calls) == len({specs[q['source_id']]['batch_id'] for q in requests}), 'PREPARE_NOT_SHARED'
        assert all(len({identity for request_id, identity in factory.calculate_calls
                        if specs[next(q['source_id'] for q in requests if q['request_id'] == request_id)]['batch_id'] == batch}) == 1
                   for batch, _ in factory.prepare_calls), 'CONTEXT_NOT_REUSED'
        for row in features:
            q = next(q for q in requests if q['source_id'] == row['source_id'])
            spec = specs[row['source_id']]
            i = q['component_ids'].index(row['component_id'])
            number = factory.value + i + row['native_security_id'] - 90001
            assert row['raw_kind'] == kind(spec, row['component_id']), 'DECLARED_KIND'
            assert row['state'] == factory.state, 'STATE_LOSS'
            assert row['raw_value'] == (toy_value(number, row['raw_kind']) if factory.state == 'FINITE' else None), 'LITERAL_STUB_VALUE'
            if factory.state == 'FINITE':
                expected_type = int if row['raw_kind'] == 'integer' else str if row['raw_kind'] in ('rational_exact', 'decimal80_text') else float
                assert type(row['raw_value']) is expected_type, 'TYPE_COERCION'
            assert row['source_version'] == spec['source_version'], 'SOURCE_VERSION'
            assert row['effective_project_version'] == spec['effective_project_version'] and row['origin'] == 'REAL', 'PROJECT_OR_ORIGIN_RELABELED'
            assert row['latest_required_input_at'] == scope['clock'], 'CLOCK_LOSS'
            assert row['reference_members'] == scope['reference_members'], 'OUTPUT_REPLACED_REFERENCE_POOL'
        return features, receipt
    finally:
        # Harness cleanup only; a leak still fails above and is never credited to target.
        sys.path[:] = search_path
        for name, module in aliases.items():
            if module is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = module

def assert_rejected_or_held(entry, requests, factory, scope, expected_reason):
    """Negative worker case: bad native metadata itself is NOT a test failure.
    A faithful final wire adapter must expose native refusal or canonical error reasons.
    Request metadata may identify HELD rows, but a bad worker must never become FINITE.
    """
    before_aliases = {name:sys.modules.get(name) for name in ALIASES}
    before_path = list(sys.path)
    def check_cleanup():
        clean = sys.path == before_path and all(sys.modules.get(name) is module for name,module in before_aliases.items())
        sys.path[:] = before_path
        for name,module in before_aliases.items():
            if module is None:sys.modules.pop(name,None)
            else:sys.modules[name] = module
        assert clean, 'MODULE_ALIAS_LEAK_ON_REFUSAL'
    try:
        features, receipt = entry(requests, context_factory=factory, scope_manifest=scope)
    except (ValueError, TypeError) as error:
        check_cleanup()
        assert expected_reason in str(error), 'UNRELATED_REFUSAL'
        return 'REJECTED_EXCEPTION'
    check_cleanup()
    expected_keys = {
        (q['source_id'], component, int(native.split(':')[1]), q['score_period'],
         digest(q['parameters']), digest(q['context_manifest_id']))
        for q in requests for component in q['component_ids']
        for native in q['security_ids_or_output_pool_id']
    }
    keys = [tuple(row[key] for key in ('source_id','component_id','native_security_id',
            'score_period','parameter_hash','context_manifest_hash')) for row in features]
    assert len(keys) == len(set(keys)) and set(keys) == expected_keys, 'BAD_WORKER_KEYS_LOST'
    assert all(row['state'] in ('HELD','REJECTED') and row['raw_value'] is None for row in features), 'BAD_WORKER_BECAME_FINITE'
    for row in features:
        reasons = row.get('reason_codes', [row.get('reason', '')])
        assert any(expected_reason in str(reason) for reason in reasons), 'IDENTITY_ERROR_REASON_LOST'
    return 'EXPLICIT_HELD_OR_REJECTED'
