"""OSAP internal scoring. No outcome data or executable trading signals are consumed."""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import hashlib
from importlib.metadata import version
import json
from pathlib import Path
import uuid

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parent
PROJECT = ROOT.parents[1]
KEYS = ['permno', 'yyyymm']
SOURCE_FILES = {
    'raw': '公开数据/Firm Level Characteristics/Predictors.parquet',
    'signed': '公开数据/Firm Level Characteristics/signed_predictors_dl_wide.parquet',
}
INTERNAL_COLUMNS = ['security_id', 'yyyymm', 'score']
BLOCKERS = ['historical_eligibility_unverified', 'historical_symbol_mapping_unverified',
            'input_availability_unverified', 'minimum_history_unverified',
            'research_rules_not_frozen', 'consumer_handoff_not_accepted']


class ContractError(ValueError):
    pass


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open('rb') as f:
        for chunk in iter(lambda: f.read(8 * 1024 * 1024), b''):
            h.update(chunk)
    return h.hexdigest()


def write_json(path: Path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2, allow_nan=False) + '\n')


def validate_months(months):
    if not months or len(set(months)) != len(months):
        raise ContractError('months must be nonempty and unique')
    for m in months:
        if type(m) is not int or not (190001 <= m <= 210012) or not 1 <= m % 100 <= 12:
            raise ContractError(f'invalid yyyymm: {m}')


def load_config(path: Path):
    cfg = json.loads(path.read_text())
    required = {'schema_version', 'status', 'snapshot', 'months', 'factors', 'processing'}
    if set(cfg) != required or cfg['schema_version'] != 1 or cfg['status'] != 'internal_draft':
        raise ContractError('unsupported configuration schema or status')
    validate_months(cfg['months'])
    if cfg['processing'] != ['validate_keys', 'validate_values', 'orient_once', 'cross_section_rank']:
        raise ContractError('unsupported processing order')
    names = [f['factor_id'] for f in cfg['factors']]
    if not names or len(set(names)) != len(names):
        raise ContractError('factor definitions must be nonempty and unique')
    for f in cfg['factors']:
        if f['source_representation'] not in SOURCE_FILES or f['direction'] not in (-1, 1):
            raise ContractError('invalid representation or direction')
        if f['source_sign_applied'] is not (f['source_representation'] == 'signed'):
            raise ContractError('sign_applied contradicts source representation')
        if f['unit'] != 'decimal_ratio' or f['score_method'] != 'average_percentile':
            raise ContractError('unsupported units or ranking')
        if not f['definition_version'] or not f['minimum_history'] or not f['source_field']:
            raise ContractError('incomplete factor definition')
    return cfg


def verify_snapshot(cfg):
    snap = cfg['snapshot']
    base = PROJECT / snap['path']
    manifest_path = base / 'manifest.json'
    if sha256(manifest_path) != snap['manifest_sha256']:
        raise ContractError('snapshot manifest changed')
    manifest = json.loads(manifest_path.read_text())
    if manifest['dataset_commit'] != snap['dataset_commit'] or manifest['code_commit'] != snap['code_commit']:
        raise ContractError('source version mismatch')
    files = {v['path']: v for v in manifest['files']}
    needed = {SOURCE_FILES[f['source_representation']] for f in cfg['factors']}
    needed.add('公开数据/SignalDoc.csv')
    verified = {}
    for name in sorted(needed):
        expected = files[name]['sha256']
        if sha256(base / name) != expected:
            raise ContractError(f'source hash mismatch: {name}')
        verified[name] = expected
    docs = pd.read_csv(base / '公开数据/SignalDoc.csv', usecols=['Acronym', 'Sign'])
    for f in cfg['factors']:
        row = docs.loc[docs['Acronym'].eq(f['factor_id']), 'Sign']
        if len(row) != 1 or row.iloc[0] != f['direction'] or f['factor_id'] != f['source_field']:
            raise ContractError('definition does not match versioned SignalDoc')
        code = base / f['formula_source']
        if sha256(code) != f['formula_sha256']:
            raise ContractError('formula source changed')
        verified[f['formula_source']] = f['formula_sha256']
    return base, verified


def read_factor(base: Path, definition: dict, months: list[int]):
    """Projection is deliberately restricted: no return, label or future quote columns."""
    validate_months(months)
    path = base / SOURCE_FILES[definition['source_representation']]
    cols = KEYS + [definition['source_field']]
    return pq.read_table(path, columns=cols, filters=[('yyyymm', 'in', months)]).to_pandas()


def score_factor(frame: pd.DataFrame, definition: dict, months: list[int]):
    validate_months(months)
    field = definition['source_field']
    if set(frame.columns) != set(KEYS + [field]):
        raise ContractError('input must contain only keys and the declared factor')
    if frame[KEYS].isna().any().any():
        raise ContractError('null source key')
    for key in KEYS:
        values = pd.to_numeric(frame[key], errors='raise')
        if not np.isfinite(values).all() or not values.eq(np.floor(values)).all():
            raise ContractError('nonintegral or infinite source key')
    if frame['permno'].le(0).any() or not frame['yyyymm'].isin(months).all():
        raise ContractError('invalid security id or unexpected month')
    if frame.duplicated(KEYS).any():
        raise ContractError('duplicate permno-month')
    representation = definition['source_representation']
    if representation not in SOURCE_FILES or definition['source_sign_applied'] is not (representation == 'signed'):
        raise ContractError('ambiguous source direction')
    if definition['direction'] not in (-1, 1):
        raise ContractError('invalid direction')
    values = pd.to_numeric(frame[field], errors='raise').astype(float)
    rows = frame[KEYS].copy()
    rows['permno'] = rows['permno'].astype('int64')
    rows['yyyymm'] = rows['yyyymm'].astype('int64')
    rows['security_id'] = 'CRSP:PERMNO:' + rows['permno'].astype(str)
    rows['source_value'] = values
    rows['raw_value'] = values if representation == 'raw' else values * definition['direction']
    rows['oriented_value'] = values * definition['direction'] if representation == 'raw' else values
    rows['exclusion_reason'] = np.select([values.isna(), ~np.isfinite(values)],
                                         ['missing_factor', 'nonfinite_factor'], default='')
    rows['quality_valid'] = rows['exclusion_reason'].eq('')
    rows['score'] = rows['oriented_value'].where(rows['quality_valid']).groupby(rows['yyyymm']).rank(
        method='average', pct=True)
    # Quality validity is not historical eligibility or point-in-time availability.
    rows['eligibility_status'] = 'unverified'
    rows['availability_status'] = 'unverified'
    rows['history_status'] = 'unverified'
    return rows.sort_values(['yyyymm', 'permno']).reset_index(drop=True)


def export_production_signals(*args, **kwargs):
    """Reserved boundary. Evidence-backed production handoff is not implemented yet."""
    raise ContractError('production handoff blocked: ' + ', '.join(BLOCKERS))


def export_internal_batch(rows, definition, month, destination, provenance):
    """One complete OSAP source slice, explicitly NOT an approved equity universe."""
    destination.mkdir(parents=True, exist_ok=False)
    rows = rows.loc[rows['yyyymm'].eq(month)].copy()
    valid = rows.loc[rows['quality_valid'], INTERNAL_COLUMNS]
    if valid.duplicated(['security_id', 'yyyymm']).any() or not np.isfinite(valid['score']).all():
        raise ContractError('invalid internal output')
    valid.to_csv(destination / 'internal_scores.csv', index=False, float_format='%.17g')
    rows.to_csv(destination / 'factor_quality.csv', index=False, float_format='%.17g')
    counts = rows['exclusion_reason'].value_counts()
    meta = {
        'schema_version': 1, 'batch_id': destination.parent.name + '-' + destination.name,
        'factor_id': definition['factor_id'], 'definition': definition, 'yyyymm': month,
        'scope': 'osap_source_slice_not_approved_universe', 'production_deliverable': False,
        'production_blockers': BLOCKERS,
        'signal_available_at': None, 'expires_at': None,
        'market_timezone': 'America/New_York', 'forecast_horizon': 'draft_one_calendar_month_open_to_open',
        'universe_version': None, 'eligible_count': None, 'input_row_count': len(rows),
        'quality_valid_count': len(valid), 'excluded_count': len(rows) - len(valid),
        'exclusions': {k: int(v) for k, v in counts.items() if k},
        'source_slice_status': 'empty_source_slice' if rows.empty else 'complete_requested_source_slice',
        'score_status': 'no_valid_scores' if valid.empty else 'internal_scores_only',
        'provenance': provenance,
        'files': {name: sha256(destination / name) for name in ['internal_scores.csv', 'factor_quality.csv']},
    }
    write_json(destination / 'manifest.json', meta)
    check_batch(destination)
    return meta


def check_batch(path: Path):
    meta = json.loads((path / 'manifest.json').read_text())
    if meta['production_deliverable'] or meta['signal_available_at'] is not None:
        raise ContractError('internal batch incorrectly marked deliverable')
    for name, digest in meta['files'].items():
        if sha256(path / name) != digest:
            raise ContractError('batch file hash mismatch')
    data = pd.read_csv(path / 'internal_scores.csv', dtype={'security_id':str, 'yyyymm':'int64', 'score':float})
    if data.columns.tolist() != INTERNAL_COLUMNS:
        raise ContractError('internal score whitelist violated')
    if data.isna().any().any() or data.duplicated(['security_id', 'yyyymm']).any():
        raise ContractError('invalid exported keys or values')
    if not np.isfinite(data['score']).all() or not data['score'].between(0, 1, inclusive='right').all():
        raise ContractError('invalid exported score')
    if not data['yyyymm'].eq(meta['yyyymm']).all() or len(data) != meta['quality_valid_count']:
        raise ContractError('batch readback count or month mismatch')
    quality = pd.read_csv(path / 'factor_quality.csv', keep_default_na=False)
    if len(quality) != meta['input_row_count'] or len(data) + meta['excluded_count'] != len(quality):
        raise ContractError('batch completeness mismatch')
    return meta


def run(config_path: Path):
    cfg = load_config(config_path)
    base, verified = verify_snapshot(cfg)
    run_id = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ') + '-' + uuid.uuid4().hex[:8]
    destination = ROOT / 'runs' / run_id
    destination.mkdir(parents=True)
    write_json(destination / 'config.json', cfg)
    provenance = {'dataset_commit': cfg['snapshot']['dataset_commit'], 'code_commit': cfg['snapshot']['code_commit'],
                  'source_hashes': verified, 'config_sha256': sha256(config_path),
                  'framework_sha256': sha256(Path(__file__)), 'environment':
                  {pkg: version(pkg) for pkg in ['pandas', 'numpy', 'pyarrow']}}
    summary = {'run_id': run_id, 'status': 'internal_partial_step5', 'production_blockers': BLOCKERS,
               'provenance': provenance, 'batches': []}
    for definition in cfg['factors']:
        source = read_factor(base, definition, cfg['months'])
        rows = score_factor(source, definition, cfg['months'])
        for month in cfg['months']:
            name = f'{definition["factor_id"]}-{month}'
            meta = export_internal_batch(rows, definition, month, destination / name, provenance)
            summary['batches'].append({k: meta[k] for k in ['batch_id', 'input_row_count', 'quality_valid_count',
                                                          'excluded_count', 'source_slice_status', 'score_status']})
    write_json(destination / 'summary.json', summary)
    return destination


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('config', type=Path)
    args = parser.parse_args()
    print(run(args.config).resolve())
