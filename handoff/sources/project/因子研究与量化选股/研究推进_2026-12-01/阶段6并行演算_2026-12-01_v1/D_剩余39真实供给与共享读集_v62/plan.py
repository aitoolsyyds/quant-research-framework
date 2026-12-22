"""Freeze metadata-only physical and logical read plans. Never decode a data page."""
import argparse
from collections import Counter
from datetime import datetime
import hashlib
import io
import json
from pathlib import Path
import resource
import struct

import pyarrow as pa
import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
BASE = HERE.parent
PROJECT = BASE.parents[2]
CTL = BASE.parents[1] / '中控/新中控接手_2026-12-01'
MIB = 1 << 20
CONTROL_LIMIT = 32 * MIB
FOOTER_LIMIT = 4 * MIB
OUTPUT_LIMIT = 8 * MIB
FAMILIES = {'DYNAMIC34': 34, 'AGEFAM2': 2, 'HISTORY2': 2, 'BETA1': 1}
OSAP = 'OSAP:2026.10:'
QUOTE = 'A_正式月度61精确预热物理计划_v67'
CONTROL = {}
FOOTERS = {}


def sha(data):
    return hashlib.sha256(data).hexdigest()


def read_control(path):
    path = Path(path).resolve()
    if str(path) in CONTROL:
        raise ValueError(f'repeated control read: {path}')
    with path.open('rb') as stream:
        remaining = CONTROL_LIMIT - sum(x['bytes'] for x in CONTROL.values())
        data = stream.read(remaining + 1)
    if len(data) > remaining:
        raise ValueError('control cap')
    CONTROL[str(path)] = {'bytes': len(data), 'sha256': sha(data)}
    return data


def document(path):
    return json.loads(read_control(path))


def check_stat(path, pin):
    observed = path.stat()
    if observed.st_size != pin['bytes'] or observed.st_mtime_ns != pin['mtime_ns']:
        raise ValueError(f'frozen size or mtime mismatch: {path}')


def quote_footer(pin):
    path = Path(pin['path'])
    check_stat(path, pin)
    with path.open('rb') as stream:
        stream.seek(-8, io.SEEK_END)
        trailer = stream.read(8)
        length, magic = struct.unpack('<I4s', trailer)
        if magic != b'PAR1' or length + 12 > pin['bytes']:
            raise ValueError(f'invalid Parquet trailer: {path}')
        start = pin['bytes'] - 8 - length
        if sum(x['bytes'] for x in FOOTERS.values()) + length + 8 > FOOTER_LIMIT:
            raise ValueError('footer cap')
        stream.seek(start)
        footer = stream.read(length)
    check_stat(path, pin)
    if len(footer) != length:
        raise ValueError(f'truncated footer: {path}')
    FOOTERS[str(path)] = {'start': start, 'end_exclusive': pin['bytes'],
                          'bytes': length + 8, 'sha256_footer_only': sha(footer + trailer)}
    return pq.read_metadata(pa.BufferReader(b'PAR1' + footer + trailer)), start


def quote_plan(plan):
    prior_fields = list(plan['logical_columns'])
    fields = prior_fields + ['open']
    reused = Counter()
    added_open = 0
    parts = []
    for part in plan['physical_parts']:
        pin = part['source']
        metadata, footer_start = quote_footer(pin)
        names = metadata.schema.names
        if metadata.num_row_groups != pin['row_groups'] or metadata.num_rows != pin['rows']:
            raise ValueError(f'row group mismatch {pin["path"]}')
        groups = []
        file_starts = [0]
        for rg in range(metadata.num_row_groups):
            file_starts.append(file_starts[-1] + metadata.row_group(rg).num_rows)
        for old in part['row_groups']:
            rg = old['row_group']
            group = metadata.row_group(rg)
            if old['rows'] != group.num_rows:
                raise ValueError(f'row count mismatch {pin["path"]}:{rg}')
            accepted = {x['column']: x for x in old['chunks']}
            spans = {}
            for field in fields:
                cell = group.column(names.index(field))
                offsets = [x for x in [cell.data_page_offset, cell.dictionary_page_offset]
                           if x is not None and x >= 4]
                start = min(offsets)
                size = cell.total_compressed_size
                end = start + size
                if size <= 0 or end > footer_start:
                    raise ValueError(f'invalid column span {pin["path"]}:{rg}:{field}')
                if field in accepted:
                    old_cell = accepted[field]
                    if (start, end, size) != (old_cell['offset'], old_cell['end_exclusive'],
                                               old_cell['compressed_bytes']):
                        raise ValueError(f'A67 span drift {pin["path"]}:{rg}:{field}')
                    reused[field] += size
                else:
                    added_open += size
                spans[field] = [start, end, cell.total_uncompressed_size]
            ordered = sorted((a, b) for a, b, _ in spans.values())
            if any(a[1] > b[0] for a, b in zip(ordered, ordered[1:])):
                raise ValueError(f'overlapping selected chunks {pin["path"]}:{rg}')
            groups.append({'row_group': rg, 'rows': group.num_rows,
                           'file_row_start': file_starts[rg], 'date_min': old['date_min'],
                           'date_max': old['date_max'], 'native_min': old['native_min'],
                           'native_max': old['native_max'], 'chunks': spans})
        parts.append({'pin': pin, 'source_identity': part['source_identity'], 'groups': groups})
    original = sum(reused.values())
    if original != plan['totals']['13_col_compressed_bytes']:
        raise ValueError('A67 total mismatch')
    selected_groups = sum(len(p['groups']) for p in parts)
    if len(parts) != 64 or selected_groups != 731:
        raise ValueError('A67 physical scope mismatch')
    return {'status': 'A67_64_BUCKETS_PLUS_OPEN_EXACT_METADATA_ONLY',
            'columns': fields, 'range_format': '[start, end_exclusive, uncompressed_bytes]',
            'files': len(parts), 'row_groups': selected_groups,
            'physical_rows_upper': sum(g['rows'] for p in parts for g in p['groups']),
            'column_chunks': len(fields) * selected_groups,
            'a67_13_column_bytes': original, 'added_open_compressed_bytes': added_open,
            'narrow_formulaic_market_fields': {k: (added_open if k == 'open' else reused[k])
                                                 for k in ['open','high','low','close','volume']},
            'union_compressed_bytes': original + added_open, 'physical_parts': parts,
            'namespace': plan['source_locator_namespace'],
            'limitations': ['A67 row-group selection reused. Per-date actual population and full absence proof are separate.',
                            'Offsets are compressed column chunks, not a consumer actual-I/O guarantee.',
                            'This covers typed base shards only. Relevant accepted overlays/quarantine states require their own binding.',
                            'Do not decode the A67 13 again if a conforming once-read prepared market cache is available.']}


def source_rows(index, audit, formal, exact, fixed_info):
    audit = {x['family']: x for x in audit['families']}
    formal_ids = {k: {x['source_id'] for x in formal['rows'] if x['family'] == k}
                  for k in FAMILIES}
    rows = []
    for family, expected in FAMILIES.items():
        current = index['families'][family]
        ids = current['sources']
        if len(ids) != expected or set(ids) != set(audit[family]['source_ids']) or set(ids) != formal_ids[family] or set(ids) != set(fixed_info[family]['source_ids']):
            raise ValueError(f'profile ID mismatch: {family}')
        for sid in ids:
            rows.append({'source_id': sid, 'family': family,
                         'fixed_real_entry': fixed_info[family]['component_entry'],
                         'fixed_real_version': fixed_info[family]['effective_component_version'],
                         'formal_output_grid': 'DAILY' if sid.startswith('FORMULAIC101:') else 'MONTHLY'})
    if len({x['source_id'] for x in rows}) != 39 or len(rows) != 39:
        raise ValueError('expected 39 disjoint sources')
    exact_by_id = {x['source_id']: x for x in exact}
    if set(exact_by_id) != formal_ids['DYNAMIC34']:
        raise ValueError('unexpected DYNAMIC mapping')
    for row in rows:
        if row['source_id'] not in exact_by_id:
            continue
        source = exact_by_id[row['source_id']]
        binding = source['binding']
        math = source['exact_formula']
        row.update(source_version=source['source_version'],
                   original_formula=math if isinstance(math,str) else math['own_notation'],
                   roles=binding['role_bindings'], files_or_fields=source['required_fields'],
                   registered_parameters=binding['parameters'], original_project_version=binding['project_version'],
                   window=source['source_window'], window_unit=source['source_window_unit'],
                   source_input_frequency=source['source_input_frequency'],
                   state_and_missing=source['source_missing_zero_branches'],
                   original_clock_contract=source['source_clock'],
                   endpoint_policy=source['source_endpoint_policy'],
                   variant_key=binding['variant_key'])
    return rows


def indexed_stat(item):
    pin = {k: item[k] for k in ['path','bytes','mtime_ns']}
    check_stat(Path(pin['path']), pin)
    return pin


def existing_plans(ary, beta):
    history_parts = []
    for part in ary['files']:
        result = {'part_id': part['part_id'], 'source_ranges': part['source_ranges']}
        for role in ('facts', 'quality'):
            item = part[role]
            result[role] = dict(indexed_stat(item), row_groups=len(item['row_groups']),
                                projected_compressed_bytes=sum(g['projected_compressed_bytes'] for g in item['row_groups']),
                                prior_sha=item['accepted_sha256_NOT_REHASHED'])
        history_parts.append(result)
    legs = [dict(indexed_stat(p), row_groups=len(p['row_groups']), rows=p['rows']) for p in beta['parts']]
    if (len(history_parts),len(legs),sum(x['row_groups'] for x in legs),sum(x['rows'] for x in legs)) != (177,64,576,35797987):
        raise ValueError('historical physical plan mismatch')
    return {'G5_ARY_superset_existing_projection': {
                'index': str(BASE / 'D_余七项核心与总体方案_v21/shared_cohort_projection_plan.json'),
                'facts_columns': ary['facts_columns'], 'quality_columns': ary['quality_columns'],
                'footer_totals_from_pinned_v21': ary['footer_totals'], 'parts': history_parts,
                'qualification_not_from_G5': True,
                'needs_targeted_next_metadata': 'Tie current G5 report identity, provider currency, historical per-ID coverage, native/revision/notice and following-session metadata to exact facts/quality keys. V21 budget proves existing three numerical fields and its own controls only. Any additional columns get exact RG footer budget from existing D55/D56 cached metadata or approved residual footer reads.'},
            'V16_Beta_daily_existing_projection': {
                'index': str(BASE / 'D_Beta全范围实际runner_v27/source_manifest.json'),
                'rows': beta['rows'], 'compressed_column_bytes': beta['compressed_column_bytes'],
                'fields': beta['parts'][0]['columns'], 'parts': legs,
                'limits': 'Verified narrow historical projection through 202012 only. Prefer already accepted tail intermediates with compatible membership and clock proof. If extending, reconcile 2021–25 references and the first consecutive-session seam before combining.'}}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--out', required=True, type=Path)
    args = parser.parse_args()
    out = args.out.resolve()
    if out.parent != HERE or out.exists():
        raise ValueError('use a new child of the D62 directory')
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    index = document(CTL/'统一REAL已验八类当前产物索引_v1.json')
    cross = document(CTL/'当前跨日期接口验收索引_v1.json')
    scope = document(CTL/'正式样本计算范围_v1.json')
    rules = document(CTL/'正式样本计算共用规则_v1.json')
    current = document(CTL/'当前计算验收版本.json')
    audit = document(BASE/'B_正式范围八类最小适配审计_v47/family_audit.json')
    formal = document(BASE/'B_正式范围八类最小适配审计_v47/source_index527.json')
    fixed_info = document(BASE/'D_REAL统一交付就绪盘点_v45/batch_inventory.json')
    exact = document(BASE/'C_横截面34共享上下文_v36/exact34_specs.json')
    a67q = document(BASE/QUOTE/'exact_quote_readset.json')
    schedule = document(BASE/QUOTE/'qualification_scoring_clock_profile.json')
    adopted = document(CTL/'A67精确读集与研究时钟中控限定验收_v1.json')
    monthly_grid = document(CTL/'A66月度网格与V4编码独立中控限定验收_v1.json')['grid']
    a60 = document(BASE/'A_试点网格与物理读集_v60/grid_and_counts.json')
    ary = document(BASE/'D_余七项核心与总体方案_v21/shared_cohort_projection_plan.json')
    beta = document(BASE/'D_Beta全范围实际runner_v27/source_manifest.json')
    a70 = document(CTL/'A70真实校准交付与恢复字节一致性中控核验_v1.json')
    d22 = document(BASE/'D_收入研发共享输入_v22/active_entry.json')
    v16 = document(BASE/'A_市场历史共享输入_v16/catalog.json')
    extra_roles = document(HERE/'roles_five.json')
    binding_inputs = [BASE/'D_月龄缺观测时钟修复_v53/adapter.py',
                      BASE/'C_横截面时钟缓存修复_v38/component.py',
                      BASE/'C_REAL动态截面34接入_v47/native033_overlay.py',
                      BASE/'C_A64历史排名滞后时点修复_v68/adapter.py',
                      BASE/'D_收入研发真实计算runner_v24/predictors.py',
                      BASE/'D_收入研发实现数值合同_v23/rd_numeric_policy.py',
                      BASE/'D_原生月龄与尾部Beta三项共享上下文_v39/component.py',
                      BASE/'A_FAM_Beta数学与投影预算_v18/math_kernel.py',
                      BASE/'D_市场共享投影与消费runner_v26/beta_v2_preparation_v1/native_policy.py',
                      CTL/'收入研发V22修正共享输入数据语义中控验收_v1.json',
                      CTL/'动态月度两项恢复供给限定中控验收_v1.json',
                      CTL/'月龄与年轻证券动量完整目标池计算中控验收_v1.json',
                      CTL/'Beta质量条件原生参考域V2中控采用_v1.json']
    for path in binding_inputs:
        read_control(path)
    columns_control = BASE.parents[1]/'数据备份/OSAP_2026.10/公式源码/解压源码/CrossSection-9f053398c4995651d822e90d81526d0644c6f3e5/Signals/pyCode/Predictors'
    for name in ('MomRev','MomVol','FirmAge','FirmAgeMom','MeanRankRevGrowth','RDAbility','BetaTailRisk'):
        read_control(columns_control/(name+'.py'))
    rows = source_rows(index, audit, formal, exact, fixed_info)
    assert set(extra_roles) == {row['source_id'] for row in rows if 'roles' not in row}
    for row in rows:
        row.update(extra_roles.get(row['source_id'], {}))
        if row['source_id'].startswith('FORMULAIC101:'):
            row['daily_role_units_ref'] = 'next_execution_plan.json#units'
    q = quote_plan(a67q)
    previous = existing_plans(ary, beta)
    profiles = [x for x in cross['entries'] if x['family'] in ('DYNAMIC34_AGEFAM2','HISTORY2_BETA1')]
    assert sum(x['sources'] for x in profiles) == 39
    periods = schedule['periods']
    assert len(periods) == 192 and sum(p['eligible_security_months'] for p in periods) == monthly_grid['eligible_securitymonths']
    anchors = [p for p in periods if p['period_id'] in ('201001','201801','202012','202512')]
    pilot = []
    for p in anchors:
        sample = a60['sample_ids'][p['qualification_effective_date_NY']]
        assert len(sample) == len(set(sample)) == 4
        pilot.append({'period_id':p['period_id'],'endpoint':p['observation_endpoint'],
                      'score_at':p['proposed_minimum_score_clock'], 'full_output_pool_count':p['eligible_security_months'],
                      'sample_output_ids':['SHARADAR:'+str(n) for n in sample]})
    assert len(pilot) == 4 and all(p['actual_qualification_published_at'] is None for p in periods)
    coverage = {'formal_study_period':scope['study_output_period'], 'scope_status':scope['status'],
                'native_definitions':scope['native_definitions'], 'study_market':rules['scope']['output_universe'],
                'artificial_acceptance':profiles, 'fixed_202012_authority_status':current.get('status'),
                'fixed_202012': {k:{z:index['families'][k][z] for z in ('source_count','rows','acceptance','commit')} for k in FAMILIES},
                'formal_output_grids':{'daily_sources':32,'monthly_sources':7},
                'monthly_output_denominator':{'periods':192,'eligibility_keys':monthly_grid['eligible_securitymonths'],
                    'expected_component_keys':7*monthly_grid['eligible_securitymonths'],
                    'by_period':[{k:p[k] for k in ('period_id','eligible_security_months',
                         'observation_endpoint','qualification_effective_date_NY','proposed_minimum_score_clock')} for p in periods]},
                'daily_output_denominator':{'expression':'32 * sum(exact dated daily output eligibility count)',
                    'verified_full_daily_eligibility_keys':None,
                    'next':'Build separate actual-calendar and delayed daily qualification manifest. Do not multiply 192-month count by 32 or infer from A60 84 dates.'},
                'optional_pilot':{'targets':pilot,'selected_security_periods':16,'selected_unique_native':len({n for p in pilot for n in p['sample_output_ids']}),
                    'keys':624,'daily_32_sampled_output_keys':512,'monthly_7_sampled_output_keys':112,
                    'daily_sample_status':'four chosen daily endpoint snapshots; validation only, formal daily calendar unchanged',
                    'reference_denominator':'Per-node complete historical market/cohort snapshot. Selected targets restrict emission only.'},
                'clock':{'adoption':adopted['clock_profile_adopted'],'rules':schedule['proposed_profile'],'strict_pit':False},
                'A70':{'status':a70['status'],'independent_numeric':a70['independent_numeric_against_C76_accepted'],
                    'scope':'separate 61-source calibration; can reuse accepted physical inputs/schema/codec and conditional calendar proof under same pins, never reads A70 factor results or assumes full-range monthly cells'},
                'historical_base_metadata':{'V16_cutoff':v16['historical_cutoff'],'D22_active_version':d22['version']}}
    disk = {'source_roles_windows.json': rows, 'shared_quote_readset.json': q,
            'existing_reference_readsets.json': previous, 'grids_and_authority.json':coverage}
    for path in ['next_execution_plan.json','README.md']:
        read_control(HERE/path)
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    if rss > (1 << 30):
        raise ValueError('RSS cap')
    out.mkdir()
    for name,obj in disk.items():
        (out/name).write_text(json.dumps(obj,ensure_ascii=False,separators=(',',':'))+'\n')
    metrics = {'started_work':'metadata-only planning', 'ended_at':datetime.now().astimezone().isoformat(),
        'pid':__import__('os').getpid(), 'control_reads':len(CONTROL), 'control_bytes':sum(x['bytes'] for x in CONTROL.values()),
        'footer_files':len(FOOTERS),'footer_bytes':sum(x['bytes'] for x in FOOTERS.values()),
        'source_column_page_bytes':0,'real_factor_calls':0,'old_factor_value_reads':0,'large_payload_hashes':0,
        'rss_bytes_darwin':rss,'arrow_cpu_threads':pa.cpu_count(),'arrow_io_threads':pa.io_thread_count(),
        'control_caps':[CONTROL_LIMIT,FOOTER_LIMIT,OUTPUT_LIMIT], 'control_pins':CONTROL, 'footer_ranges':FOOTERS}
    (out/'work_receipt.json').write_text(json.dumps(metrics,ensure_ascii=False,indent=2)+'\n')
    if sum(p.stat().st_size for p in out.iterdir()) > OUTPUT_LIMIT:
        raise ValueError('output cap')
    print(json.dumps({k:v for k,v in metrics.items() if k not in ('control_pins','footer_ranges')},ensure_ascii=False), flush=True)
    print(f'39 unique, {q["row_groups"]} groups, {q["union_compressed_bytes"]} union compressed bytes',flush=True)


if __name__ == '__main__':
    main()
