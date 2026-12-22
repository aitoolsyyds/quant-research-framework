"""Verify emitted metadata keys and freeze the bounded D62 deliverable."""
import hashlib
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
RUN = HERE / 'run'
FILES = (
    'README.md', 'next_execution_plan.json', 'residual_scope.json', 'roles_five.json',
    'plan.py', 'freeze.py', 'run_shell.log',
    'run/source_roles_windows.json', 'run/shared_quote_readset.json',
    'run/existing_reference_readsets.json', 'run/grids_and_authority.json',
    'run/work_receipt.json',
)


def load(path):
    return json.loads((HERE / path).read_bytes())


def info(path):
    path = HERE / path
    data = path.read_bytes()
    return {'path': str(path), 'bytes': len(data), 'sha256': hashlib.sha256(data).hexdigest()}


def main():
    targets = [HERE / s for s in ['delivery_manifest.json','READY.json']]
    if any(p.exists() for p in targets):
        raise ValueError('delivery already exists')
    source = load('run/source_roles_windows.json')
    q = load('run/shared_quote_readset.json')
    r = load('run/existing_reference_readsets.json')
    g = load('run/grids_and_authority.json')
    w = load('run/work_receipt.json')
    gap = load('residual_scope.json')
    future = load('next_execution_plan.json')
    assert len(source) == len(set(s['source_id'] for s in source)) == 39
    assert sum(s['formal_output_grid'] == 'DAILY' for s in source) == 32
    assert all(row['roles'] and row['window'] for row in source)
    counts = [len(p['groups']) for p in q['physical_parts']]
    spent = sum(c[1] - c[0] for p in q['physical_parts'] for y in p['groups']
                for c in y['chunks'].values())
    assert len(counts) == 64 and sum(counts) == 731 and spent == q['union_compressed_bytes']
    assert 0 < q['added_open_compressed_bytes'] == spent - q['a67_13_column_bytes']
    assert w['source_column_page_bytes'] == w['real_factor_calls'] == w['old_factor_value_reads'] == 0
    assert w['footer_bytes'] < 4 * (1 << 20) and w['control_bytes'] < 32 * (1 << 20)
    assert w['arrow_cpu_threads'] == w['arrow_io_threads'] == 2 and w['rss_bytes_darwin'] < (1 << 30)
    assert g['monthly_output_denominator']['expected_component_keys'] == 3427739
    assert g['daily_output_denominator']['verified_full_daily_eligibility_keys'] is None
    assert g['optional_pilot']['keys'] == 624 and g['optional_pilot']['selected_unique_native'] == 14
    assert len(r['G5_ARY_superset_existing_projection']['parts']) == 177
    assert len(r['V16_Beta_daily_existing_projection']['parts']) == 64
    assert gap['status'] == 'READY_METADATA_WITH_REAL_SUPPLY_GAPS'
    assert future['status'] == 'PLAN_ONLY_BODY_AND_FORMULAS_REQUIRE_SEPARATE_EXECUTION_SCOPE'
    files = {p:info(p) for p in FILES}
    assert sum(x['bytes'] for x in files.values()) < 8 * (1 << 20)
    aggregate = {'status':'D62_METADATA_PLAN_COMPLETE_REAL_SUPPLY_NOT_RUN',
                 'files':files,
                 'execution':{'command':'../../../../.venv-qlib/bin/python -B plan.py --out run','PID':w['pid'],
                              'tool_chunk':'7bbecf','exit':0,'scope':'metadata and quote footer only'},
                 'open_scope':['complete dated daily reference and output qualification',
                               'ARY uncovered as-of reference and entity/currency controls',
                               '2021–25 market tail and common monthly history extension',
                               'explicit real supply compatibility with D53/C68'],
                 'no_effects_or_source_pages_read':True}
    targets[0].write_text(json.dumps(aggregate,ensure_ascii=False,indent=2)+'\n')
    manifest = info(targets[0])
    targets[1].write_text(json.dumps({'status':aggregate['status'],'manifest':manifest,'sources':39,
                                     'pilot_output_keys_planned':624,'native_usage':'unrun_real_supply'},
                                    ensure_ascii=False,indent=2)+'\n')
    assert all(info(p) == pin for p,pin in files.items())
    print(json.dumps({'manifest':manifest,'files':len(files),'bytes':sum(p['bytes'] for p in files.values()),
                      'unique_sources':len(source),'physical_spans':q['column_chunks'],
                      'monthly_keys':3427739,'pilot_keys':624},ensure_ascii=False),flush=True)


if __name__ == '__main__':
    main()
