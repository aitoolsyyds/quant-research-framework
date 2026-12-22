"""Read named controls only and export the exact PRICE265 route index."""
from collections import Counter
from hashlib import sha256
from pathlib import Path
import json
import os
import resource
import sys

OUT = Path(__file__).resolve().parent
NUM = OUT.parent
BOARD = NUM.parent.parent
CONTROL = BOARD / '中控/新中控接手_2026-12-01'
WORKSPACE = BOARD.parent
TA = BOARD / '资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input'
READ_LIMIT = 32 * 1024**2
PROFILE = 'PRICE265_NATIVE_HISTORY_ASOF_XNAS_DAILY_V1_CANDIDATE'
FOLDERS = {
    'A62': ('A_PRICE265跨日期人工供给_v62', 'cb07e3034c4b8f2631b4dbafeaee16efba9ba17adbc96ea9604bee52e60070b1'),
    'B56': ('B_PRICE265真实拼接修复_v56', '731244de182473bbfaf91db3838b515fd603ab4bbecba75dc9f1779cda34d46d'),
    'B57': ('B_PRICE265跨日期真实计算试点_v57', 'fd83b7ded6437297f1606493081e9ab5e19484ed9ae9f47648c23f2f35616487'),
    'C44': ('C_REAL价格265共享接入_v44', '43970e7d71ff19d78fca07e35c2389d339c10585ed64c3021361bb8350de1589'),
    'C39': ('C_有限窗口135共享上下文_v39', 'f0689ccdc1058477a5a3ccce43d2553e1768c2e86834a121ec85517e31418268'),
    'C41': ('C_蜡烛61共享上下文_v41', 'c924216b18d84f3384ae9572872cb253d5c67da54bc3000c02c136b5697cbbb6'),
    'B28': ('B_递归77共享上下文_v28', '03badf9d08e4b9e4f657989000bfdc8b88435dbce6996e00fcbec8d80cc57557'),
    'D46': ('D_REAL统一计算入口_v46', 'aa885e2df4cec897113bc3643e7ccf1a4e99088c1394c7434f98b5ffcf59f818'),
    'B47': ('B_正式范围八类最小适配审计_v47', 'b367b1dedd89e9e698e8fba655de9b855f3c6583346e81a48177a97fc92ee16b'),
}
ledger = {}
total_reads = 0


def pin(path, expected=None):
    global total_reads
    if path in ledger:
        raise ValueError(f'Duplicate control read: {path}')
    size = path.stat().st_size
    if size + total_reads > READ_LIMIT:
        raise ValueError('Control read budget exceeded')
    raw = path.read_bytes()
    record = {'bytes': len(raw), 'sha256': sha256(raw).hexdigest()}
    if len(raw) != size or expected and any(record[k] != expected[k] for k in expected):
        raise ValueError(f'Control identity or size mismatch: {path}')
    ledger[path] = record
    total_reads += size
    return raw


def bundle(code, names):
    folder, digest = FOLDERS[code]
    root = NUM / folder
    manifest = json.loads(pin(root / 'delivery_manifest.json', {'sha256': digest}))
    members = manifest['files']
    if isinstance(members, dict):
        members = [dict(value, relative_path=key) for key, value in members.items()]
    entries = {}
    for row in members:
        name = row.get('relative_path') or row.get('path')
        path = root / name
        if path in {root / name for name in names}:
            entries[path.name] = dict(bytes=row['bytes'], sha256=row['sha256'])
    if entries.keys() != set(names):
        raise ValueError(f'Selected members absent from {code}: {set(names) - entries.keys()}')
    return {name: pin(root / name, entries[name]) for name in names}


def decoded(code, *names):
    return {name: json.loads(value) for name, value in bundle(code, names).items()}


def by_id(routes):
    out = {route['_sid']: route for route in routes}
    if len(out) != len(routes):
        raise ValueError('Duplicate source in route catalog')
    return out


def save(name, obj):
    (OUT / name).write_text(json.dumps(obj, ensure_ascii=False, indent=2, allow_nan=False) + '\n')


def index():
    a62 = bundle('A62', ['scoped.py'])['scoped.py'].decode()
    assert '"TALIB::RSI": "2018-01-02", "TALIB::STC": "1997-12-31"' in a62
    assert 'DECLARED_SEED_NOT_IN_SUPPLIED_PREFIX' in a62
    bundle('B56', ['price_native.py'])
    small_scope = bundle('B57', ['README.md'])['README.md'].decode()
    assert '424' in small_scope and '5,056' in small_scope
    plan = decoded('C44', 'plan.json')['plan.json']
    finite = by_id(decoded('C39','routes135.json')['routes135.json']['routes'])
    candle = decoded('C41','routes61.json','actual_OHLC_dependencies.json')
    candle_deps = candle['actual_OHLC_dependencies.json']
    candles = by_id(candle['routes61.json']['routes'])
    recursive = decoded('B28', 'bindings.json')['bindings.json']['records']
    catalog = decoded('D46','catalog.json')['catalog.json']['records']
    coverage = decoded('B47','source_index527.json')['source_index527.json']
    for f in ('正式样本计算范围_v1.json','正式样本计算共用规则_v1.json',
              '当前正式样本计算批次.json','B57价格265跨日期真实试点中控限定验收_v1.json',
              'STC精确unity区间证书真实计算中控验收_v1.json',
              'Hilbert与MAMA完整状态四项限定真实计算中控验收_v1.json',
              'STC旧689区间新端点证书中控验收_v1.json'):
        pin(CONTROL / f)
    for folder, names in [
        ('A_正式月度61网格与列式原型_v66', ['README.md','READY.json']),
        ('A_正式月度61精确预热物理计划_v67', ['README.md','READY.json','qualification_scoring_clock_profile.json']),
        ('B_PRICE265原生供给与open读集_v54', ['全期实现路径.md']),
    ]:
        for name in names:
            pin(NUM / folder / name)
    for folder in ('ema','fractal','ichimoku','cdlhikkake','cdlhikkakemod'):
        pin(TA / folder / f'{folder}.c')
    for path in (WORKSPACE/'AGENTS.md', WORKSPACE/'总体规划与验收标准.md', BOARD/'AGENTS.md',
                 WORKSPACE/'.agents/skills/data-pit-audit/SKILL.md'):
        pin(path)
    governance = Path('/Users/LOCAL_USER/Documents/项目/AI应用产出/全局项目治理')
    experience_dir = governance/'规则与经验'
    pin(experience_dir/'审阅入口.md')
    current = json.loads(pin(experience_dir/'CURRENT.json'))
    experience = json.loads(pin(experience_dir/'releases'/f"{current['release']}.json"))
    pin(governance/'共享技能适配/当前Codex适配.md')

    universe_map = {row['source_id']: row['family'] for row in coverage['rows']}
    assert len(universe_map) == len(coverage['rows']) == len(catalog) == 527
    assert set(universe_map) == set(catalog) and len(coverage['skip6']) == 6
    assert len(plan['source_ids']) == 265 and set(plan['source_ids']) == set(plan['records'])
    assert set(plan['source_ids']) == {sid for sid,fam in universe_map.items() if fam == 'PRICE265'}
    assert {sid for sid,x in plan['records'].items() if x['group']=='S03'} == set(recursive)
    assert {sid for sid,x in plan['records'].items() if x['group']=='S02'} == set(candles) == set(candle_deps)

    records = []
    candle_confirmation = {'TALIB::CDLHIKKAKE', 'TALIB::CDLHIKKAKEMOD'}
    finite_confirmation = {'TALIB::FRACTAL'}
    for sid, meta in sorted(plan['records'].items()):
        final = catalog[sid]
        group = meta['group']
        assert final['parameters'] == meta['parameters'], sid
        assert final['source_version'] == meta['source_version'], sid
        mode = {'S01':'FINITE_WINDOW','S02':'CANDLE','S03':'RECURSIVE'}[group]
        subtype = None
        initialization = None
        selected = None
        seed_date = None
        minimum = None
        candle_container_bars = None
        family_condition = 'EXACT_EXISTING_DEPENDENCIES_ON_NEW_SCOPED_AXIS'
        if group == 'S03':
            definition = recursive[sid]
            selected = definition['accepted_route']
            assert definition['effective_project_version'] == meta['project_version'], sid
            assert final['effective_project_version'] == definition['source_fixed_project_reference'], sid
            assert selected['parameters'] == meta['parameters'], sid
            assert set(final['components']) == set(definition['outputs']), sid
            subtype = definition['kind']
            initialization = definition['seed_policy']
            assert initialization == 'DECLARED_CONTEXT_SEED_NO_RESET', sid
            seed_date = {'TALIB::RSI':'2018-01-02','TALIB::STC':'1997-12-31'}.get(
                sid, selected.get('registered_seed_start'))
            assert seed_date
            minimum = definition['minimum_prefix_bars']
            family_condition = 'NAMED_NATIVE_START_PROFILE_REQUIRES_ADOPTION'
            if sid == 'TALIB::STC':
                family_condition = 'KEEP_REGISTERED_FIXED_SCOPE_OPTIONAL_SEPARATE_CERTIFIED_NATIVE_START'
        elif group == 'S02':
            selected = candles[sid]
            subtype = candle_deps[sid]['confirmation_kind']
            candle_container_bars = candle_deps[sid]['container_bars']
            if sid in candle_confirmation:
                assert subtype == 'BOUNDED_CONFIRMATION_STATE'
                family_condition = 'EMIT_AT_CONFIRMATION_KNOWLEDGE_TIME'
        else:
            assert group == 'S01'
            selected = finite[sid]
            subtype = selected['kind']
            if sid.startswith('QLIB::'):
                mode = 'QLIB_EXPRESSION'
            elif sid.startswith('FORMULAIC101:'):
                mode = 'FORMULAIC_TIME_SERIES'
            elif sid in finite_confirmation:
                family_condition = 'OUTPUT_AT_CAUSAL_CONFIRMATION_SESSION'
            elif sid == 'TALIB::ICHIMOKU':
                family_condition = 'RAW_CALCULATION_ENDPOINT_PRESERVE_NO_PLOT_DEDUCTION'
        if group != 'S03':
            assert final['effective_project_version'] == meta['project_version'] == selected['project_version'], sid
        assert selected['route_id'] == meta['selected_route_id'], sid
        records.append({
            'source_id': sid,
            'profile_candidate': PROFILE,
            'family': mode,
            'subtype': subtype,
            'original_group': group,
            'source_version': meta['source_version'],
            'accepted_project_version_unchanged': final['effective_project_version'],
            'component_context_project_version': meta['project_version'],
            'source_fixed_reference': meta['source_fixed_reference'],
            'catalog_contract_hash': final['contract_hash'],
            'registration_scope_project_version': final['registration_scope_project_version'],
            'selected_route_id': meta['selected_route_id'],
            'parameters': meta['parameters'],
            'field_roles': meta['fields'],
            'role_contract': meta['role_contract'],
            'field_mask_contract': meta['field_masks'],
            'input_basis': meta['input_basis'],
            'input_frequency': 'XNAS_DAILY_SESSIONS',
            'formal_output_grid': 'DAILY_NATIVE_ENDPOINTS',
            'monthly_sampling': 'SEPARATE_EXPLICIT_QUERY_OF_DAILY_VALUES_NO_FREQUENCY_RECOMPUTE',
            'components': final['components'],
            'component_raw_kind': final['raw_kind_contract'],
            'accepted_leaf_policy': meta['leaf_dependency_policy'],
            'validation_seed_date_B57': seed_date,
            'registered_seed_profile_detail': selected.get('registered_prefix_profile'),
            'recursive_kernel_seed_policy': initialization,
            'minimum_recursive_prefix_bars': minimum,
            'candle_container_bars': candle_container_bars,
            'candidate_adoption_condition': family_condition,
        })
    counts = Counter(row['family'] for row in records)
    seed_counts = Counter(row['validation_seed_date_B57'] for row in records if row['validation_seed_date_B57'])
    assert counts == dict(FINITE_WINDOW=78, RECURSIVE=77, CANDLE=61, QLIB_EXPRESSION=42, FORMULAIC_TIME_SERIES=7)
    assert seed_counts == {'2018-01-02':76,'1997-12-31':1}
    assert sum(len(row['components']) for row in records) == 316
    assert sum(len(row['components']) for row in records if row['validation_seed_date_B57'] == '2018-01-02') == 106
    save('source_profile265.json', {'profile': PROFILE, 'records': records})
    save('metadata_audit.json', {
        'status':'EXACT_METADATA_CLASSIFICATION_ONLY', 'main_pid':os.getpid(),
        'observed_rows':len(records),'observed_components':316,
        'family_counts': counts, 'fixed_seeds': seed_counts, 'candle_confirmation_sources': sorted(candle_confirmation),
        'formal_527_partition': Counter(universe_map.values()), 'kept_skipped_count': len(coverage['skip6']),
        'B57_before_seed_explanation': '106 selected components x 4 security endpoints of 2010-01 = 424',
        'control_reads_exact_in_this_process': total_reads, 'control_paths':[
            dict(path=str(path),**info) for path,info in ledger.items()
        ],
        'earlier_manual_inspections': 'Named controls only. Not instrumented byte-by-byte. Terminal outputs and inspected sizes bounded separately; not part of exact process sum.',
        'rss_bytes': resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * (1 if sys.platform == 'darwin' else 1024),
        'factors_called':0, 'real_payload_reads':0, 'old_answer_payload_reads':0, 'effect_runs':0,
        'experience': {'release':current,'applied':['BASE-RESPONSE-STYLE'],
                       'effective_seen':[row['id'] for row in experience['entries'] if row['status']=='effective']},
    })
    print(f'B63 PID={os.getpid()} SOURCE265 COMPONENT316 CONTROLS={total_reads} FACTOR_CALLS=0')


if __name__ == '__main__':
    index()
