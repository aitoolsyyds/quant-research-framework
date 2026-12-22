"""Targeted rejection tests on pinned real incomplete metadata; no fake complete dataset."""
from copy import deepcopy
import json
from pathlib import Path
import tempfile

from readiness import ROOT, REQUIREMENTS, digest, evaluate, require_prediction_ready


def main():
    contract = ROOT / 'config/真实小样就绪合同_v1.json'
    cfg = json.loads(contract.read_text())
    report = evaluate(contract)
    checks = []

    def record(name, condition):
        assert condition, name
        checks.append({'name':name,'status':'PASS'})

    record('real incomplete source rejected', report['status']=='REJECTED' and report['prediction_allowed'] is False)
    record('all eight capabilities have exact unmet requirements',
           set(report['gates'])==set(REQUIREMENTS) and all(
               gate['status']=='UNSATISFIED' and gate['missing_checks']==REQUIREMENTS[name]
               for name,gate in report['gates'].items()))
    record('13 real artifacts hash-match; 2 real requests failed',
           sum(v['status']=='hash_matches_only' for v in report['download_observations'])==13
           and len(report['download_failures'])==2)
    observed=report['observed_sample_limits']
    record('sample limits preserved, not promoted to working universe',
           observed['sec_osap_accepted_matches']==0 and observed['sec_osap_unresolved_rows']==3
           and observed['historical_sic_rows']==3 and observed['public_demo_date_range']==[200601,200612]
           and observed['next_open_labels_constructed']==0)
    try:
        require_prediction_ready(report)
    except ValueError as e:
        record('prediction caller explicitly blocked', 'prediction blocked:' in str(e) and 'prices' in str(e))
    else:
        raise AssertionError('prediction was allowed')
    record('no producer/controller approval inferred from hash matches',
           'no_controller_acceptance_for_exact_contract_manifest_and_plan' in report['global_reasons'])
    with tempfile.TemporaryDirectory(dir=ROOT) as temp:
        temp=Path(temp)
        bad=deepcopy(cfg); bad['manifest']['sha256']='0'*64
        p=temp/'bad_manifest_binding.json';p.write_text(json.dumps(bad))
        result=evaluate(p)
        record('changed manifest version rejected before capability promotion',
               not result['prediction_allowed'] and 'changed from pinned version' in result['global_reasons'][0])
        bad=deepcopy(cfg);bad['plan']['sha256']='0'*64
        p=temp/'bad_plan_binding.json';p.write_text(json.dumps(bad))
        result=evaluate(p)
        record('changed rule version rejected',not result['prediction_allowed'] and 'changed from pinned version' in result['global_reasons'][0])
        bad=deepcopy(cfg)
        # Deliberately mis-route the ACTUAL incomplete result file as a capability proof.
        bad['capability_reports']['prices']=cfg['context_evidence']['sample_results']
        p=temp/'misrouted_partial_report.json';p.write_text(json.dumps(bad))
        result=evaluate(p)
        record('actual sample JSON is not a validated price capability report',
               not result['prediction_allowed'] and 'unsupported_or_mismatched_capability_schema' in result['gates']['prices']['reasons'])
        result=evaluate(contract,cfg['context_evidence']['sample_results'])
        record('data-owner sample file cannot act as controller acceptance',
               not result['prediction_allowed'] and 'acceptance must be controller-owned' in result['global_reasons'])
    frozen_contract = ROOT/'config/真实小样就绪合同_v2.json'
    frozen_report = evaluate(frozen_contract)
    record('accepted method freeze alone does not authorize prediction',
           frozen_report['method_plan_frozen'] is True and frozen_report['prediction_allowed'] is False
           and len(frozen_report['gates']) == 8
           and all(v['status']=='UNSATISFIED' for v in frozen_report['gates'].values()))
    old=json.loads((ROOT/'config/检验预登记草案_v1.json').read_text())
    new=json.loads((ROOT/'config/检验预登记草案_v2.json').read_text())
    fixed=['direction','period','splits','primary_metrics','uncertainty','multiple_comparisons',
           'industry_and_size','secondary_horizons_calendar_months']
    record('directions, splits, metric/HAC/test family unchanged',all(old[k]==new[k] for k in fixed))
    record('two baselines and coverage explicitly separate',
           {'eligible_universe_equal_weight','scored_paired_equal_weight'} <= set(new['cross_section_rules']['baselines'])
           and 'eligible_total' in new['cross_section_rules']['coverage_report']['counts'])
    record('last-score interval and no-shortening policy explicit',
           {'last_score','not_matured','matured_missing','no_truncation','delisting_unresolved'} <= set(new['primary_label']['end_of_sample'])
           and len(new['primary_label']['row_interval_audit']['checks'])==8)
    record('adoption separated from historical statistics',
           {'statistical_evidence','stability','coverage_and_anomalies','known_selection_bias','adoption','tradability'} <= set(new['failure_and_decision']))
    previous=json.loads((ROOT/'交付索引.json').read_text())
    record('previous accepted scoring delivery unchanged',all(digest(ROOT/name)==expected for name,expected in previous['files'].items()))
    result={'status':'PASS_rejection_and_plan_revision_checks_only', 'checks':checks,
            'contract_sha256':digest(contract),'frozen_contract_sha256':digest(frozen_contract),'readiness_sha256':digest(ROOT/'readiness.py'),
            'test_sha256':digest(Path(__file__)), 'v2_plan_sha256':digest(ROOT/'config/检验预登记草案_v2.json'),
            'no_complete_dataset_or_positive_readiness_case_constructed':True}
    (ROOT/'就绪校验针对性验证.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps({'checks_passed':len(checks),'report':str(ROOT/'就绪校验针对性验证.json')},ensure_ascii=False))


if __name__=='__main__':
    main()
