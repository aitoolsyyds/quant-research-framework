"""Validate configuration references and schemas only. No features, scores or outcomes."""
import argparse
import csv
from datetime import datetime, timezone
import gzip
import json
from pathlib import Path

from readiness import bound_file, digest, ROOT


def check_resource_binding(ref, indexed, originals, snapshot_root):
    binding = ref.get('binding')
    if binding not in ('snapshot_index', 'source_manifest'):
        raise ValueError('unsupported resource binding: ' + str(binding))
    table = indexed if binding == 'snapshot_index' else originals
    if ref['key'] not in table:
        raise ValueError('resource binding key not found: ' + ref['key'])
    expected = table[ref['key']]
    if binding == 'snapshot_index':
        relative = Path(ref['key'])
        if relative.is_absolute() or '..' in relative.parts:
            raise ValueError('invalid snapshot resource key')
        expected_path = snapshot_root / relative
    else:
        expected_path = Path(expected['path'])
    path = Path(ref['path'])
    if not path.is_absolute() or path.resolve() != expected_path.resolve():
        raise ValueError('resource path does not match bound entry: ' + ref['key'])
    if (ref['sha256'] != expected['sha256'] or ref['bytes'] != expected['bytes']
            or path.stat().st_size != ref['bytes']):
        raise ValueError('resource binding size or hash mismatch: ' + ref['key'])
    return path


def validate(path):
    cfg=json.loads(path.read_text())
    if cfg['schema_version']!=1 or cfg['stage']!='data_configuration_only':
        raise ValueError('unsupported data configuration')
    if cfg['permissions']!={'read_sources':True,'validate_configuration':True,'compute_features':False,
                            'score_or_rank':False,'test_effectiveness':False,'backtest':False,'production_export':False}:
        raise ValueError('configuration must not authorize research execution')
    scope=cfg['target_scope']
    if scope['listing_market']!='Nasdaq' or scope['security_type']!='historical_common_equity' or scope['eligible_universe_ref'] is not None:
        raise ValueError('target scope or unresolved eligibility changed')
    if any(value is not None for value in cfg['research_parameters'].values()):
        raise ValueError('data configuration cannot approve research parameters')
    binding=cfg['version_bindings']
    index=json.loads(bound_file(binding['snapshot_index']).read_text())
    manifest=json.loads(bound_file(binding['source_manifest']).read_text())
    receipt=json.loads(bound_file(binding['delivery_receipt']).read_text())
    if index['source_manifest_sha256']!=binding['source_manifest']['sha256']:
        raise ValueError('snapshot and manifest not the same version')
    indexed={x['path']:x for x in index['files']}
    originals={x['path']:x for x in manifest['source_records']}
    snapshot_root=Path(binding['snapshot_index']['path']).resolve().parent
    checks=[]
    for key,item in cfg['resources'].items():
        ref=item['ref']
        p=check_resource_binding(ref,indexed,originals,snapshot_root)
        result={'resource':key,'version_binding':'PASS','path_matches_bound_entry':'PASS','exists_and_size':'PASS','content_hash_recomputed':False,
                'schema_check':'not_applicable_or_documented_source_schema'}
        # Small metadata content only; do not rehash/re-audit bulk source or full date QA.
        if item['format']=='json':
            bound_file(ref)
            result['content_hash_recomputed']=True
            content=json.loads(p.read_text())
            for field in item.get('required_json_keys',[]):
                if field not in content:raise ValueError(key+': missing JSON field '+field)
            if key=='field_mapping':
                prices=content['prices']
                if content['version']!=3 or prices['has_header'] is not False or prices['source_columns']!=['date','open','high','low','close','volume'] or prices['date_format']!='%m/%d/%Y':
                    raise ValueError('F1 price contract changed')
            result['schema_check']='PASS'
        elif item['format'] in ['csv','csv_gzip']:
            op=gzip.open if item['format']=='csv_gzip' else open
            with op(p,'rt',encoding='utf-8-sig',newline='') as stream:
                header=next(csv.reader(stream))
            if header!=item['columns']:
                raise ValueError('CSV header mismatch: '+key)
            result['schema_check']='PASS_header_only_no_row_scan'
        checks.append(result)
    collection=cfg['price_series_collection']
    prefix=collection['source_path_prefix']
    series=[x for x in manifest['source_records'] if x['path'].startswith(prefix)]
    if len(series)!=collection['expected_series_count'] or len(series)!=receipt['price_rows']['completed_series']:
        raise ValueError('price collection version/count mismatch')
    keys=set()
    for row in series:
        if row['status']!='downloaded' or row['integrity_status']!='PASS' or row['sha256']!=row['verified_sha256']:
            raise ValueError('manifested price source not accepted for byte integrity')
        if row['columns']!=collection['source_columns'] or row['adjustment_mode'] not in collection['modes']:
            raise ValueError('price manifest schema changed')
        key=(row['symbol'],row['adjustment_mode'],row['sha256'])
        if key in keys:raise ValueError('duplicate source-series key')
        keys.add(key)
    archive_counts={}
    for name,collection in cfg['archive_collections'].items():
        records=[x for x in manifest['source_records'] if x['path'].startswith(collection['source_path_prefix'])]
        if len(records)!=collection['expected_archives'] or any(x['status']!='downloaded' for x in records):
            raise ValueError('archive collection mismatch: '+name)
        archive_counts[name]=len(records)
    bound_file(cfg['supplementary_rules']['ff49_ranges'])
    pending=cfg['pending_dependencies']
    for key,item in pending.items():
        if item['status']!='WAIT' or item['artifact_ref'] is not None or not item['reason']:
            raise ValueError('pending evidence silently promoted: '+key)
        if item.get('provider_directory') and not Path(item['provider_directory']).is_dir():
            raise ValueError('provider directory does not exist: '+key)
    gates=cfg['purpose_gates']
    if set(gates)!={'close','ohl','volume','financial','industry','reference'}:
        raise ValueError('purpose gates missing or unexpected')
    for purpose,gate in gates.items():
        if gate['research_allowed'] is not False or gate['engineering_read_allowed'] is not True:
            raise ValueError('purpose permissions changed: '+purpose)
        if set(gate['resources'])-set(cfg['resources']):
            raise ValueError('unknown resource: '+purpose)
        if set(gate['wait_dependencies'])-set(pending):
            raise ValueError('unknown pending dependency: '+purpose)
    for purpose in ['close','ohl','volume']:
        if any(x.startswith(('financial','industry')) for x in gates[purpose]['wait_dependencies']):
            raise ValueError('unrelated financial/industry global gate on price purpose')
    reference=gates['reference']['subcontracts']
    if set(reference)!={'French_period_returns','FRED_rate_quotes'}:
        raise ValueError('reference source contracts must distinguish returns and rate quotes')
    fred=reference['FRED_rate_quotes']
    if (fred['fields']!=['observation_date','DGS10','DTB3']
            or fred['not_a_daily_investment_return'] is not True
            or fred['available_at'] is not None):
        raise ValueError('FRED quote schema or interpretation mismatch')
    for contract in reference.values():
        if set(contract['resources'])-set(cfg['resources']):
            raise ValueError('unknown reference subcontract resource')
    legacy=cfg['legacy_research_references']
    bound_file(legacy['method_plan'])
    bound_file(legacy['candidate_intake'])
    if legacy['active_for_execution'] is not False:
        raise ValueError('legacy plan cannot auto-authorize experiments')
    return {'status':'PASS_configuration_readability_only','config_sha256':digest(path),
            'validator_sha256':digest(Path(__file__)),'checked_at_utc':datetime.now(timezone.utc).isoformat(),
            'snapshot_index_sha256':binding['snapshot_index']['sha256'],
            'resource_checks':checks,'price_series_metadata_checked':len(series),'archive_metadata_checked':archive_counts,
            'bulk_source_content_rehashed':False,'price_rows_or_QA_rows_scanned':0,
            'pending_dependency_count':len(pending),
            'purpose_permissions':{k:{'engineering_read_allowed':v['engineering_read_allowed'],
                                      'research_allowed':v['research_allowed'],'wait_dependencies':v['wait_dependencies']} for k,v in gates.items()},
            'experiment_execution_authorized':False,'historical_universe_accepted':False}


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('config',type=Path)
    parser.add_argument('--output',type=Path,required=True)
    args=parser.parse_args()
    if not args.output.resolve().is_relative_to(ROOT):parser.error('output must stay in research framework directory')
    result=validate(args.config)
    args.output.write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps({k:result[k] for k in ['status','price_series_metadata_checked','pending_dependency_count','experiment_execution_authorized']},ensure_ascii=False))
