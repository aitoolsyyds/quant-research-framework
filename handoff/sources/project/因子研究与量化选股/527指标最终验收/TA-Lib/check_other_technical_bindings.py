"""Bind the remaining TA-Lib indicators to exact authority and exercised routes."""
from collections import Counter, defaultdict
from hashlib import sha256
import json
from pathlib import Path
from zipfile import ZipFile

import yaml

HERE = Path(__file__).resolve().parent
FACTORS = HERE.parents[1]
STAGE = FACTORS/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
AUTHORITY = FACTORS/'定义权威复核_2026-12-10'
CARDS = FACTORS/'资料整理/全量因子指标目录_2026-12-01/technical/talib_catalog_all_v3.json'
COMMIT = '092329eef3c36a7d7894cede70d8c685e0673516'


def read(path):
    return json.loads(path.read_text())


def normalize_type(value):
    if value in ('float', 'float64', 'real'):
        return 'real'
    if value == 'integer':
        return value
    raise ValueError(f'Unsupported declared type {value}')


def main():
    catalog = read(STAGE/'D_REAL统一计算入口_v46/catalog.json')['records']
    bridge = read(STAGE/'C_REAL价格265共享接入_v44/plan.json')['records']
    finite_route = {r['_sid']:r for r in read(STAGE/'C_有限窗口135共享上下文_v39/routes135.json')['routes']}
    recur_binding = read(STAGE/'B_递归77共享上下文_v28/bindings.json')['records']
    parameter_check = {r['source_id']:r for r in read(AUTHORITY/'technical_parameter_check.json')}
    cards = {r['id']:r for r in read(CARDS)['records']}
    finite_outputs = HERE/'有限窗口_本轮有界重跑/outputs.json'
    recur_outputs = HERE/'递归前缀_本轮有界重跑/main_checkpoint_ARTIFICIAL.json'
    exercised = {k:v['rows'] for k,v in read(finite_outputs).items()}
    grouped = defaultdict(list)
    for row in read(recur_outputs)['rows']:
        grouped[row['source_id']].append(row)
    assert set(grouped).isdisjoint(exercised)
    exercised.update(grouped)
    rows = {}
    with ZipFile(AUTHORITY/'talib_official_pinned.zip') as archive:
        for sid,c in catalog.items():
            if not sid.startswith('TALIB::') or sid.startswith('TALIB::CDL'):
                continue
            key = sid.split('::')[1].lower()
            group = bridge[sid]['group']
            assert group in ('S01','S03')
            actual = recur_binding[sid]['accepted_route'] if group=='S03' else finite_route[sid]
            declaration = bridge[sid]
            p = parameter_check[sid]
            assert not p['issues'] and not p['nondefault']
            assert actual['parameters']==c['parameters']==p['parameters']==declaration['parameters']
            assert actual['route_id']==declaration['selected_route_id']
            rel = f'ta_codegen/input/{key}/{key}'
            cbody = archive.read(f'ta-lib-{COMMIT}/{rel}.c')
            metadata = archive.read(f'ta-lib-{COMMIT}/{rel}.yaml')
            spec = yaml.safe_load(metadata)
            assert spec['name']==sid.split('::')[1]
            assert c['source_version']==COMMIT==actual['_source_version']
            assert p['author_defaults']==p['normalized_parameters']=={x['name']:x['default'] for x in spec.get('optional_inputs',[]) or []}
            assert cards[sid]['formula_or_executable_rule']['definition_c'] in cbody.decode()
            source_outputs = [x['name'] for x in spec['outputs']]
            destination = c['components']
            assert len(source_outputs)==len(destination)
            assert source_outputs==destination or (len(source_outputs)==1 and source_outputs==['outReal'] and destination in ([sid],['outDCPhase']))
            x = exercised[sid]
            assert len(x)==4*len(destination),sid
            assert set(r['component_id'] for r in x)==set(destination) and {r['status'] for r in x}=={'VALID'},sid
            pairs = [dict(official=s['name'],project=d,scalar_type=s['type']) for s,d in zip(spec['outputs'],destination)]
            for mapping in pairs:
                got = {normalize_type(r['scalar_kind']) for r in x if r['component_id']==mapping['project']}
                if got!={mapping['scalar_type']}:
                    raise ValueError((sid,mapping,got))
            occurrences = {key:sum(xr['component_id']==key for xr in x) for key in destination}
            assert all(n==4 for n in occurrences.values())
            entry = actual.get('source_entry') or {}
            seed = actual.get('registered_seed_start') or ({'TALIB::RSI':'2018-01-02','TALIB::STC':'1997-12-31'}.get(sid))
            rows[sid] = {'official_formula':f'https://github.com/TA-Lib/ta-lib/blob/{COMMIT}/{rel}.c',
                         'official_parameters':f'https://github.com/TA-Lib/ta-lib/blob/{COMMIT}/{rel}.yaml',
                         'official_formula_sha256':sha256(cbody).hexdigest(),'official_parameters_sha256':sha256(metadata).hexdigest(),
                         'parameter_values':p['normalized_parameters'],'local_extra_settings':p['global_settings'],
                         'official_input_schema':spec['inputs'],'actual_market_fields':declaration['fields'],
                         'output_mapping':pairs,'effective_project_version':c['effective_project_version'],
                         'route_id':actual['route_id'],'group':group,'source_build_group':actual.get('group'),
                         'minimum_window_or_prefix':(recur_binding[sid].get('minimum_prefix_bars') if group=='S03' else entry.get('container_bars')),
                         'fixed_seed_start':seed,'local_entry':c['component_path'],
                         'verified_synthetic_positions':len(x),'definition_signoff':'CONTINUE_PURPOSE_BOUNDARY_AND_CLOUD_REVIEW'}
    assert len(rows)==155 and Counter(x['group'] for x in rows.values())=={'S01':78,'S03':77}
    number = sum(r['verified_synthetic_positions'] for r in rows.values())
    payload = {'verified':155,'components':sum(len(r['output_mapping']) for r in rows.values()),'sample_outputs':number,
               'source_fixtures':{x.name:sha256(x.read_bytes()).hexdigest() for x in (finite_outputs,recur_outputs)},
               'full_history_run_started':False,'rows':rows}
    (HERE/'非形态155_官方参数与实际绑定核对.json').write_text(json.dumps(payload,ensure_ascii=False,indent=2)+'\n')
    print(f'{len(rows)} definitions, {payload["components"]} output components, {number} verified artificial result rows')


if __name__=='__main__':
    main()
