"""Map the controller-accepted candidate specification into existing scoring definitions."""
from __future__ import annotations

import argparse
import json
from pathlib import Path

from framework import ContractError, PROJECT, SOURCE_FILES, sha256, validate_months

ROOT = Path(__file__).resolve().parent


def load_intake(ref):
    path = Path(ref['path'])
    if sha256(path) != ref['sha256']:
        raise ContractError('candidate specification hash mismatch')
    spec = json.loads(path.read_text())
    if spec['schema_version'] != '1.0.0' or spec['market'] != 'US':
        raise ContractError('unsupported candidate specification')
    factors = {f['factor_id']:f for f in spec['factors']}
    if len(factors) != len(spec['factors']) or set(factors) != set(spec['factor_order']):
        raise ContractError('duplicate or inconsistent candidate identifiers')
    rules = spec['global_rules']
    if not all(rules[k] is True for k in ['no_second_direction_flip','no_symbol_inference','no_month_to_exact_availability_inference']):
        raise ContractError('candidate boundary rules mismatch')
    for f in factors.values():
        ready = f['ready_signal_intake']
        if type(f['Sign']) is not int or f['Sign'] not in (-1,1):
            raise ContractError('invalid candidate direction')
        if f['source_key'] != ['permno','yyyymm'] or ready['required_columns'] != ['permno','yyyymm',f['source_field']]:
            raise ContractError('candidate input schema mismatch')
        if (ready['raw_representation']['score_multiplier'] != f['Sign']
                or ready['signed_representation']['score_multiplier'] != 1):
            raise ContractError('candidate direction convention mismatch')
        for representation in ['raw','signed']:
            if '公开数据/' + ready[representation+'_representation']['file'] != SOURCE_FILES[representation]:
                raise ContractError('unexpected candidate source file')
        if ready['recalculation_warmup_required'] is not False or f['execution_export']['allowed'] is not False:
            raise ContractError('unsupported warmup policy or attempted execution permission')
        if sha256(Path(f['source']['path'])) != f['source']['sha256']:
            raise ContractError('candidate formula source hash mismatch')
    return spec


def definition_from_intake(spec, factor_id, representation='raw', *, branch='ready_signal'):
    """Specification directional `score` maps to oriented_value, never percentile score."""
    if branch != 'ready_signal':
        raise ContractError('self-recalculation is not implemented; input data and history need separate acceptance')
    if representation not in SOURCE_FILES:
        raise ContractError('unknown value representation')
    matches = [f for f in spec['factors'] if f['factor_id']==factor_id]
    if len(matches) != 1:
        raise ContractError('candidate not found or duplicate')
    factor = matches[0]
    base = Path(spec['base_directory']).parent
    return {
        'factor_id':factor_id, 'definition_version':spec['spec_id'],
        'source_field':factor['source_field'], 'source_representation':representation,
        'source_sign_applied':representation=='signed', 'direction':factor['Sign'],
        'unit':'source_native_characteristic_units', 'source_value_units':factor['value_units'],
        'score_method':'average_percentile', 'input_scale_multiplier':1,
        'field_mapping':{'raw_value':'raw_value', 'signed_value':'oriented_value',
                         'score_from_raw':'oriented_value', 'score_from_signed':'oriented_value',
                         'framework_score':'within_month_average_percentile_of_oriented_value'},
        'minimum_history':{
            'branch':'ready_signal',
            'recalculation_warmup_required':factor['ready_signal_intake']['recalculation_warmup_required'],
            'ready_signal_pit_verified':False,
            'self_recalculation_supported':False,
            'self_recalculation_history_requirements':factor['self_recalculation']['history_requirements'],
        },
        'formula_source':str(Path(factor['source']['path']).relative_to(base)),
        'formula_sha256':factor['source']['sha256'],
        'source_execution_export':factor['execution_export'],
        'source_availability_limits':factor['author_signal_timing']['limits'],
    }


def load_adapter_config(path):
    cfg = json.loads(path.read_text())
    required = {'schema_version','status','intake','selected_factor_ids','representation','snapshot','months','method_freeze'}
    if set(cfg) != required or cfg['schema_version'] != 1 or cfg['status'] != 'internal_draft':
        raise ContractError('unsupported intake adapter configuration')
    validate_months(cfg['months'])
    freeze_path = Path(cfg['method_freeze']['path'])
    if sha256(freeze_path) != cfg['method_freeze']['sha256']:
        raise ContractError('method freeze record hash mismatch')
    freeze = json.loads(freeze_path.read_text())
    if (freeze['status'] != 'PASS_method_plan_only' or freeze['data_gate_remains_required'] is not True
            or sha256(Path(freeze['accepted_copy'])) != freeze['sha256']):
        raise ContractError('method freeze is not accepted or no longer matches its plan')
    if not cfg['selected_factor_ids'] or len(set(cfg['selected_factor_ids'])) != len(cfg['selected_factor_ids']):
        raise ContractError('selected factors must be nonempty and unique')
    spec = load_intake(cfg['intake'])
    if any(cfg['snapshot'][key] != spec[key] for key in ['dataset_commit','code_commit']):
        raise ContractError('candidate and data versions differ')
    if (PROJECT/cfg['snapshot']['path']/'公开数据').resolve() != Path(spec['base_directory']).resolve():
        raise ContractError('candidate source base differs from configured snapshot')
    definitions = [definition_from_intake(spec,name,cfg['representation']) for name in cfg['selected_factor_ids']]
    return cfg, spec, definitions


if __name__ == '__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('config',type=Path)
    args=parser.parse_args()
    cfg,spec,definitions=load_adapter_config(args.config)
    print(json.dumps({'spec_id':spec['spec_id'], 'spec_sha256':cfg['intake']['sha256'],
                      'selected_factors':[d['factor_id'] for d in definitions], 'method_freeze':cfg['method_freeze'],
                      'directional_score_maps_to':'oriented_value', 'framework_score':'cross_section_percentile',
                      'production_allowed':False},ensure_ascii=False))
