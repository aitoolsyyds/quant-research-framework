"""Small protocol double to test the QA harness itself. NOT a D46 implementation.
No real formula or source reader. Stub route labels deliberately confer no REAL scope.
"""
from copy import deepcopy
from harness import digest

class ContractDouble:
    def __init__(self, specs, skip6, mutation=None, trusted_scope=None):
        self.specs = specs
        self.skip6 = set(skip6)
        self.mutation = mutation
        self.trusted_scope = deepcopy(trusted_scope)

    def __call__(self, requests, *, context_factory, scope_manifest):
        if self.trusted_scope is None or digest(scope_manifest) != digest(self.trusted_scope):
            raise ValueError('HEADER_CHANGED_VS_BOUND_SCOPE')
        for request in requests:
            source = request['source_id']
            if source not in self.specs or source in self.skip6:
                raise ValueError('SOURCE_SCOPE')
            spec = self.specs[source]
            allowed = scope_manifest['output_ids'] + scope_manifest['long_id_exceptions'].get(source, [])
            if not set(request['security_ids_or_output_pool_id']) <= set(allowed):
                raise ValueError('OUTPUT_OR_LONG_ID_SCOPE')
            if request['source_version'] != spec['source_version']:
                raise ValueError('SOURCE_VERSION')
            if request['effective_project_version'] != spec['effective_project_version']:
                raise ValueError('PROJECT_VERSION')
            if request['parameters'] != spec['parameters']:
                raise ValueError('PARAMETERS')
            if request['component_ids'] != spec['components']:
                raise ValueError('COMPONENT_SCOPE')
            if request['registration_route_or_variant'] != 'PUBLIC_STUB_ROUTE:' + source:
                raise ValueError('ROUTE_SCOPE')
            if scope_manifest['scope_id'] != 'PUBLIC_SYNTHETIC_PROTOCOL_ONLY':
                raise ValueError('UNKNOWN_SCOPE')
            if scope_manifest['unit'] != 'STUB_DECLARED_UNIT':
                raise ValueError('WRONG_UNIT')
            if request['signal_available_at'] < scope_manifest['clock']:
                raise ValueError('FUTURE_INPUT_CLOCK')
        contexts = {}
        rows = []
        for request in requests:
            batch = self.specs[request['source_id']]['batch_id']
            if batch not in contexts or self.mutation == 'prepare_each_request':
                contexts[batch] = context_factory.prepare(batch, request['context_manifest_id'], scope_manifest)
            context = contexts[batch]
            if batch == 'BETA1' and context['reference_proof']['origin'] != 'REAL' and self.mutation != 'skip_beta_proof':
                raise ValueError('BETA_REFERENCE_PROOF_ORIGIN')
            if batch == 'BETA1' and (context['reference_proof']['namespace_classes'],context['reference_proof']['months'],context['reference_proof']['manifest_hash']) != (16969,277,'PUBLIC_BETA_PROOF_STUB'):
                raise ValueError('BETA_FULL_DOMAIN_BINDING')
            if context['clock'] is None:
                if self.mutation == 'signal_fallback_clock':context['clock'] = request['signal_available_at']
                else:raise ValueError('MISSING_REQUIRED_CLOCK')
            if self.mutation == 'query_not_calculate':
                continue
            native_rows = context_factory.calculate(request, contexts[batch])
            unknown_state = any(row['native_state'] not in ['FINITE','SOURCE_NULL','HELD'] for row in native_rows)
            if unknown_state and self.mutation != 'finite_prefix_state':
                raise ValueError('UNKNOWN_NATIVE_STATE')
            bad = any(row['source_id'] != request['source_id'] or row['source_version'] != request['source_version'] or row['effective_project_version'] != request['effective_project_version'] or row['origin'] != 'REAL' for row in native_rows)
            if bad and self.mutation == 'held_native_metadata':
                for row in native_rows:
                    row.update(source_id=request['source_id'], source_version=deepcopy(request['source_version']), effective_project_version=request['effective_project_version'], origin='REAL', state='HELD', raw_value=None, reason_codes=['NATIVE_WORKER_IDENTITY_MISMATCH'])
                rows.extend(native_rows)
                continue
            if bad and self.mutation != 'normalize_relabel_native':
                raise ValueError('NATIVE_WORKER_IDENTITY_MISMATCH')
            if self.mutation == 'normalize_relabel_native':
                for row in native_rows:
                    row.update(source_id=request['source_id'], source_version=deepcopy(request['source_version']), effective_project_version=request['effective_project_version'], origin='REAL')
            rows.extend(native_rows)
        if self.mutation == 'output_pool_as_reference':
            for row in rows:
                row['reference_members'] = request['security_ids_or_output_pool_id']
        if self.mutation == 'integer_to_float':
            for row in rows:
                if row['raw_kind'] == 'integer' and row['raw_value'] is not None:
                    row['raw_value'] = float(row['raw_value'])
        if self.mutation == 'drop_component' and rows:
            rows.pop()
        if self.mutation == 'module_alias_leak':
            import sys
            from types import ModuleType
            sys.modules['calculator'] = ModuleType('leaked_public_stub')
        return rows, {'evidence': 'CONTRACT_DOUBLE_ONLY_NOT_D46', 'calculation_calls': len(context_factory.calculate_calls)}
