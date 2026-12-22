"""Fail-closed evidence gate. No outcomes, prices or factor scoring are evaluated here."""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parent
PROJECT = ROOT.parents[1]

# Proof names define evidence requirements, not assumed facts about any current dataset.
REQUIREMENTS = {
    'historical_eligibility': ['historical_common_equity_rules', 'per_date_membership_including_delisted',
                               'security_type_and_exchange', 'no_future_label_backfilter'],
    'id_mapping': ['permanent_security_id', 'dated_symbol_and_company_links',
                   'overlap_and_multishare_resolution', 'unmatched_counts_and_policy'],
    'industry_and_size': ['dated_security_link_to_historical_classification', 'classification_rule_version',
                          'availability_before_score', 'point_in_time_market_cap_units'],
    'availability': ['actual_input_observable_time', 'timezone_and_exchange_calendar',
                     'revisions_and_publication_latency', 'minimum_factor_history',
                     'input_before_signal_before_entry'],
    'prices': ['raw_entry_exit_open_evidence', 'currency_and_adjustment_basis',
               'full_working_period_and_tail', 'missing_quote_and_suspension_policy'],
    'actions_and_delistings': ['split_and_dividend_reconciliation', 'historical_delisted_names',
                               'terminal_value_and_proceeds', 'unresolved_event_counts_and_exclusions'],
    'label_intervals_and_maturity': ['every_row_expected_and_actual_entry_exit', 'exact_one_month_open_to_open',
                                    'last_score_not_shortened', 'not_matured_vs_matured_missing',
                                    'delisting_interval_retained', 'all_secondary_horizon_tail'],
    'license_and_coverage': ['source_specific_local_research_permission', 'scope_and_restrictions_recorded',
                             'broad_universe_and_period_coverage', 'no_permission_inferred_from_file_presence'],
}


def digest(path):
    h = hashlib.sha256()
    with path.open('rb') as f:
        for chunk in iter(lambda: f.read(8*1024*1024), b''):
            h.update(chunk)
    return h.hexdigest()


def bound_file(ref):
    path = Path(ref['path'])
    if not path.is_absolute():
        path = PROJECT / path
    if not path.is_file():
        raise ValueError(f'missing evidence file: {path}')
    if digest(path) != ref['sha256']:
        raise ValueError(f'evidence changed from pinned version: {path}')
    return path


def read_bound_json(ref):
    return json.loads(bound_file(ref).read_text())


def inspect_downloads(manifest):
    """Legacy downloads are observed artifacts, never semantic proof of data readiness."""
    entries = manifest if isinstance(manifest, list) else manifest.get('files', [])
    results = []
    for item in entries:
        if item.get('status') == 'failed':
            results.append({'path':item.get('path'), 'status':'source_download_failed',
                            'http_status':item.get('http_status')})
            continue
        if 'sha256' not in item or 'path' not in item:
            results.append({'path':item.get('path'), 'status':'no_content_binding'})
            continue
        try:
            bound_file(item)
        except (OSError, ValueError) as e:
            results.append({'path':item['path'], 'status':'integrity_failed', 'reason':str(e)})
        else:
            results.append({'path':item['path'], 'status':'hash_matches_only',
                            'source_status':item.get('status', 'unspecified'),
                            'license_statement':item.get('license_status', 'not_supplied')})
    return results


def check_capability(name, cfg, manifest_sha, plan_sha):
    ref = cfg['capability_reports'].get(name)
    if not ref:
        return {'status':'UNSATISFIED', 'reasons':['no_versioned_capability_report'],
                'missing_checks':REQUIREMENTS[name]}
    reasons = []
    try:
        proof = read_bound_json(ref)
        if not isinstance(proof, dict):
            raise ValueError('capability report must be an object')
        if proof.get('schema_version') != 1 or proof.get('capability') != name:
            reasons.append('unsupported_or_mismatched_capability_schema')
        if proof.get('manifest_sha256') != manifest_sha or proof.get('plan_sha256') != plan_sha:
            reasons.append('capability_report_not_for_pinned_snapshot_and_plan')
        if proof.get('status') != 'VALIDATED':
            reasons.append('capability_report_not_validated')
        coverage = proof.get('coverage', {})
        if coverage != cfg['required_coverage']:
            reasons.append('capability_coverage_not_exact_required_scope')
        checks = proof.get('checks', {})
        if not isinstance(checks, dict):
            raise ValueError('capability checks must be an object')
        for check in REQUIREMENTS[name]:
            result = checks.get(check, {})
            if not isinstance(result, dict):
                raise ValueError('capability check must be an object: ' + check)
            if (result.get('status') != 'PASS' or type(result.get('tested_count')) is not int
                    or result['tested_count'] <= 0 or type(result.get('failed_count')) is not int
                    or result['failed_count'] != 0):
                reasons.append('missing_or_failed_check:' + check)
            evidence = result.get('evidence', [])
            if not evidence:
                reasons.append('no_evidence_files:' + check)
            for file_ref in evidence:
                bound_file(file_ref)
    except (ValueError, OSError, KeyError, TypeError) as e:
        reasons.append('invalid_capability_evidence:' + str(e))
    return {'status':'UNSATISFIED' if reasons else 'EVIDENCE_CHECKED', 'reasons':reasons}


def evaluate(contract_path, acceptance_ref=None):
    cfg = json.loads(contract_path.read_text())
    report = {'schema_version':1, 'contract_path':str(contract_path.resolve()),
              'contract_sha256':digest(contract_path), 'checked_at':datetime.now(timezone.utc).isoformat(),
              'status':'REJECTED', 'prediction_allowed':False, 'production_handoff_allowed':False,
              'global_reasons':[], 'gates':{}, 'download_observations':[]}
    required = {'schema_version','contract_id','manifest','plan','required_coverage','capability_reports','context_evidence'}
    if (not isinstance(cfg, dict) or set(cfg) != required or cfg['schema_version'] != 1
            or not all(isinstance(cfg[k], dict) for k in ['required_coverage','capability_reports','context_evidence'])):
        report['global_reasons'].append('unsupported_contract_schema')
        return report
    try:
        manifest = read_bound_json(cfg['manifest'])
        plan = read_bound_json(cfg['plan'])
        context = {key:read_bound_json(ref) for key,ref in cfg['context_evidence'].items()}
        report['context_evidence_hashes'] = {key:ref['sha256'] for key,ref in cfg['context_evidence'].items()}
    except (OSError, ValueError, KeyError, TypeError) as e:
        report['global_reasons'].append(str(e))
        return report
    freeze = context.get('method_freeze')
    report['method_plan_frozen'] = bool(isinstance(freeze, dict)
        and freeze.get('status') == 'PASS_method_plan_only'
        and freeze.get('sha256') == cfg['plan']['sha256']
        and freeze.get('accepted_copy') == str(bound_file(cfg['plan']).resolve())
        and freeze.get('data_gate_remains_required') is True)
    if not report['method_plan_frozen']:
        report['global_reasons'].append('method_plan_freeze_record_missing_or_mismatched')
    report['snapshot_version'] = cfg['manifest']['sha256']
    report['plan_sha256'] = cfg['plan']['sha256']
    report['plan_status'] = plan.get('status')
    report['download_observations'] = inspect_downloads(manifest)
    if any(v['status'] in ('integrity_failed','no_content_binding') for v in report['download_observations']):
        report['global_reasons'].append('manifest_contains_unbound_or_changed_artifacts')
    # Failed probe downloads are listed; accepted replacement routes need explicit capability proof.
    report['download_failures'] = [v for v in report['download_observations'] if v['status']=='source_download_failed']
    for name in REQUIREMENTS:
        report['gates'][name] = check_capability(name, cfg, cfg['manifest']['sha256'], cfg['plan']['sha256'])
    observed = context.get('sample_results', {})
    report['observed_sample_limits'] = {k:observed.get(k) for k in [
        'scope','working_period','historical_sic_rows','sec_osap_accepted_matches','sec_osap_unresolved_rows',
        'public_demo_rows','public_demo_date_range','public_demo_is_not_working_sample',
        'next_open_labels_constructed','monthly_stock_return_labels_constructed']}
    if not acceptance_ref:
        report['global_reasons'].append('no_controller_acceptance_for_exact_contract_manifest_and_plan')
    else:
        try:
            accepted = read_bound_json(acceptance_ref)
            if not isinstance(accepted, dict):
                raise ValueError('acceptance must be an object')
            # Trust boundary is an explicit controller-owned acceptance, not producer self-approval.
            owner = bound_file(acceptance_ref).resolve()
            if not owner.is_relative_to((PROJECT/'因子研究与量化选股/中控').resolve()):
                raise ValueError('acceptance must be controller-owned')
            if (accepted.get('status') != 'PASS' or accepted.get('scope') != 'research_data_readiness'
                    or accepted.get('contract_sha256') != report['contract_sha256']
                    or accepted.get('manifest_sha256') != cfg['manifest']['sha256']
                    or accepted.get('plan_sha256') != cfg['plan']['sha256']
                    or accepted.get('capabilities') != {k:'PASS' for k in REQUIREMENTS}
                    or accepted.get('rules_frozen') is not True):
                raise ValueError('acceptance does not bind all required capabilities and frozen rules')
        except (ValueError, OSError, KeyError, TypeError) as e:
            report['global_reasons'].append(str(e))
    if not report['global_reasons'] and all(v['status']=='EVIDENCE_CHECKED' for v in report['gates'].values()):
        report['status'] = 'ACCEPTED_RESEARCH_EVIDENCE'
        report['prediction_allowed'] = True
    return report


def require_prediction_ready(report):
    if not report['prediction_allowed']:
        missing = [name for name,gate in report['gates'].items() if gate['status']!='EVIDENCE_CHECKED']
        raise ValueError('prediction blocked: ' + ', '.join(report['global_reasons'] + missing))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('contract', type=Path)
    parser.add_argument('--output',type=Path,required=True)
    parser.add_argument('--acceptance',type=Path)
    parser.add_argument('--acceptance-sha256')
    args = parser.parse_args()
    if bool(args.acceptance) != bool(args.acceptance_sha256):
        parser.error('acceptance requires both explicit path and SHA256')
    if not args.output.resolve().is_relative_to(ROOT):
        parser.error('output must remain in research-framework directory')
    ref = {'path':str(args.acceptance), 'sha256':args.acceptance_sha256} if args.acceptance else None
    result = evaluate(args.contract,ref)
    args.output.write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps({'status':result['status'], 'unsatisfied_gates':[k for k,v in result['gates'].items() if v['status']!='EVIDENCE_CHECKED'],
                      'report':str(args.output.resolve())},ensure_ascii=False))
    raise SystemExit(0 if result['prediction_allowed'] else 2)
