"""Plan committed FISCAL162 key column pages. This process never opens any page."""
import hashlib
import json
from datetime import datetime, timezone
import os
from pathlib import Path
import resource
import struct
import time

import pyarrow as pa
import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
BASE = HERE.parent
SECTOR = BASE.parent.parent
CTL = SECTOR / '中控/新中控接手_2026-12-01'
STAGE5 = BASE.parent / '阶段5顺序数据验收'
G5 = STAGE5 / '全局公共清洗有界扩展_v2/production'
A45 = BASE / 'A_REAL财报162共享输入_v45'
KEYS = ('parquet_physical_ordinal', 'k0', 'k1', 'k2', 'k3')
CONTROL_FIELDS = ('ticker', 'dimension', 'calendardate', 'date', 'reportperiod', 'fiscalperiod', 'lastupdated')
PROVENANCE = ('parquet_physical_ordinal', 'source_row_group', 'source_row_offset',
              'native_security_id', 'native_key_state', 'row_issue_mask', 'revision_state',
              'history_use_restriction', 'public_date')
VIRTUAL_CLOCKS = ('published_at', 'available_at', 'assumed_available_at')
META_CAP = 64 << 20
FOOTER_CAP = 4 << 20

def sha(raw):
    return hashlib.sha256(raw).hexdigest()

def dump(path, obj):
    path.write_text(json.dumps(obj, ensure_ascii=False, indent=2) + '\n')

def require(ok, reason):
    if not ok:
        raise ValueError(reason)

def pinned_stat(path, pin):
    st = path.stat()
    require((st.st_size, st.st_mtime_ns) == (pin['bytes'], pin['mtime_ns']), f'committed stat drift: {path}')

def amount(p, i):
    col = p.column(i)
    start = min(x for x in (col.data_page_offset, col.dictionary_page_offset) if x is not None and x > 0)
    return [start, col.total_compressed_size, col.total_uncompressed_size]

class Inputs:
    def __init__(self):
        self.control_bytes = 0
        self.footer_bytes = 0
        self.control = {}
        self.footers = []

    def metadata(self, path):
        n = path.stat().st_size
        require(self.control_bytes + n <= META_CAP, 'control metadata limit')
        data = path.read_bytes()
        require(len(data) == n, f'control size drift: {path}')
        self.control_bytes += n
        self.control[str(path)] = {'bytes': n, 'sha256': sha(data)}
        return data

    def json(self, path):
        return json.loads(self.metadata(path))

    def footer(self, path, pin):
        pinned_stat(path, pin)
        with path.open('rb', buffering=0) as inp:
            require(self.footer_bytes + 8 <= FOOTER_CAP, 'footer limit before trailer')
            inp.seek(-8, 2)
            tail = inp.read(8)
            self.footer_bytes += len(tail)
            length, magic = struct.unpack('<I4s', tail)
            require(magic == b'PAR1' and 0 < length <= pin['bytes'] - 12
                    and self.footer_bytes + length <= FOOTER_CAP, f'invalid or out-of-budget trailer: {path}')
            offset = inp.seek(-8 - length, 2)
            require(offset >= 4, f'invalid footer offset: {path}')
            body = inp.read(length)
            self.footer_bytes += len(body)
            require(len(body) == length, f'truncated footer: {path}')
        pinned_stat(path, pin)
        data = b'PAR1' + body + tail
        self.footers.append({'path': str(path), 'footer_offset': offset, 'source_bytes': length + 8,
                             'cached_sha256': sha(data)})
        return data, offset

def source_fields(spec, older, source_index, family, specs, units):
    ids = [v['source_id'] for v in source_index['rows'] if v['family'] == 'FISCAL162']
    require(len(ids) == len(set(ids)) == 162 and set(ids) == set(family['source_ids']) == set(specs) == set(units),
            'exact fiscal source-set mismatch')
    requests = {}
    for row in older['requests']:
        fields = tuple(sorted(row['required_fields']))
        require(requests.setdefault(row['source_id'], fields) == fields, 'old metadata role drift')
    require(set(requests) == set(ids), 'old metadata source-set mismatch')
    mapped = []
    for sid in ids:
        entry = specs[sid]
        context = set((entry.get('source_entry') or {}).get('numeric_fields', ['assets']))
        roles = {field.split('.', 1)[1] for role in entry.get('role_bindings', ())
                 for field in role.get('effective_fields', role.get('actual_fields', ()))
                 if field.startswith('fundamentals.') and field.split('.', 1)[1] in context}
        effective = sorted(roles or context)
        require(tuple(effective) == requests[sid], f'B36/A45 fields mismatch: {sid}')
        mapped.append({'source_id': sid, 'source_version': entry['source_version'],
                       'project_version': entry['project_version'], 'effective_fields': effective,
                       'additional_preparation_fields': sorted(context - set(effective)),
                       'dimensions_projection': ['ARY', 'ARQ']})
    union = sorted({f for row in mapped for f in row['effective_fields']})
    require(len(union) == 30 and set(union) == {f for r in mapped for f in
            r['effective_fields'] + r['additional_preparation_fields']}, 'field-union drift')
    cards = {f['name']: {key: f[key] for key in ('kind', 'decimal_precision', 'decimal_scale',
             'scale_power10', 'normalized_unit', 'currency_basis')} for f in spec['fields'] if f['name'] in union}
    require(len(cards) == 30 and all(f['kind'] == 'decimal' for f in cards.values()), 'unavailable G5 field')
    return union, mapped, cards

def main():
    start = time.monotonic()
    now = datetime.now(timezone.utc).isoformat()
    for name in ('key_plan.json', 'field_map.json', 'input_ledger.json', 'key_footers.bin'):
        require(not (HERE / name).exists(), f'output already exists: {name}')
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    audit = Inputs()
    grid = audit.json(BASE / 'A_试点网格与物理读集_v60/grid_and_counts.json')
    a60_receipt = audit.json(CTL / 'A60试点读集与限定跳过依据中控验收_v1.json')
    month_ids = ['201001', '201801', '202012', '202512']
    anchors = []
    for row in grid['monthly_grid']:
        ids = grid['sample_ids'][row['last_session']]
        require(len(ids) == len(set(ids)) == 4 and ids == grid['sample_ids'][row['decision_date']],
                'A60 dual-date selection mismatch')
        anchors.append(dict(row, security_ids=[f'SHARADAR:{n}' for n in ids]))
    target_ids = sorted({sid for row in anchors for sid in row['security_ids']})
    require([row['period_id'] for row in anchors] == month_ids and len(target_ids) == 14
            and a60_receipt['selected_native_count'] == 15, 'A60 anchor or envelope drift')
    for name in ('正式样本计算共用规则_v1.json', '正式样本计算范围_v1.json',
                 'D51财报162通知修复独立中控验收_v1.json', '单因子有效性测试前停止_用户最新指令_v1.json'):
        audit.json(CTL / name)
    for name in ('plan_keys.py', 'project_keys.py', 'plan_fact_projection.py', 'locator_reader.py'):
        audit.metadata(A45 / name)
    for path in (BASE/'D_财报非依赖通知解除修复_v51/adapter.py',
                 BASE/'D_财报162跨日期人工输入适配_v49/adapter.py',
                 BASE/'B_REAL财报162共享接入_v36/bridge.py',
                 STAGE5/'D_财报持仓/reader_increment_v1/reader_contract.json',
                 G5.parent/'bounded_kernel.py'):
        audit.metadata(path)
    state = audit.json(G5 / 'state.json')
    spec = audit.json(G5 / 'spec.json')
    accepted = audit.json(CTL / 'G5_全财报清洗中控验收_v1.json')
    qc = audit.json(G5 / state['global_key_qc']['path'])
    require(audit.control[str(G5/'state.json')]['sha256'] == 'e6ec63bf4b8517ed60e173185e8d192cb8c9fa9dd3e4de233960be9041502b2d'
            and audit.control[str(G5/'spec.json')]['sha256'] == 'aae793980f76d875585d24b0037c7f2cf7473223f8fb147b49b9883ba3fb30ff',
            'G5 accepted baseline drift')
    require(state['status'] == 'COMPLETE' and len(state['committed_parts']) == 177
            and state['committed_rows'] == state['full_source_rows'] == accepted['rows'] == 3_240_442
            and qc['full_source_global_key_acceptance'] is True, 'incomplete G5 generation')
    require(spec['candidate_keys'] == ['ticker', 'dimension', 'date', 'reportperiod'], 'G5 key role changed')
    b47 = BASE / 'B_正式范围八类最小适配审计_v47'
    family = next(f for f in audit.json(b47/'family_audit.json')['families'] if f['family'] == 'FISCAL162')
    specs = {}
    for loc in ('D_财报155上下文缺失与合并修复_v31', 'D_有符号角色七项共享上下文_v32'):
        rec = audit.json(BASE/loc/'specs.json')['records']
        require(not (specs.keys() & rec.keys()), 'duplicate spec ID')
        specs.update(rec)
    units = audit.json(BASE/'B_财报162输出单位边界_v43/unit_mapping.json')['sources']
    union, mappings, cards = source_fields(spec, audit.json(A45/'requests162_targets5.json'),
                                          audit.json(b47/'source_index527.json'), family, specs, units)
    refs = audit.json(A45/'run_shared_v3/reference_and_IO_plan.json')['references']
    refs = [x for x in refs if Path(x['path']).name != 'KHC_Assets_original_correction_overlay.json']
    for pin in refs:
        require(Path(pin['path']).stat().st_size == pin['bytes'], f'reference stat drift: {pin["path"]}')
    # One compressed-key filesystem scan is proposed even if new ticker intervals
    # are unavailable at planning time. Every group remains in the envelope.
    parts, footer_pack = [], bytearray()
    cursor = 0
    for part in sorted(state['committed_parts'], key=lambda p: p['ordinal_min']):
        pin = part['keys']
        path = G5/pin['path']
        require(part['ordinal_min'] == cursor, 'ordinal gap or overlap in committed inputs')
        block, footer_offset = audit.footer(path, pin)
        offset = len(footer_pack)
        footer_pack += block
        footer = pq.ParquetFile(pa.BufferReader(block))
        require(footer.schema_arrow.names[:5] == list(KEYS) and footer.metadata.num_rows == part['rows'],
                f'key footer schema/row drift: {path}')
        groups = []
        for i in range(footer.num_row_groups):
            rg = footer.metadata.row_group(i)
            spans = [amount(rg, n) for n in range(len(KEYS))]
            require(all(s >= 4 and c > 0 and s+c <= footer_offset for s,c,u in spans), f'invalid page span: {path}:{i}')
            groups.append({'rg': i, 'rows': rg.num_rows, 'ordinal_start': cursor, 'spans_by_column': spans})
            cursor += rg.num_rows
        require(cursor - 1 == part['ordinal_max'], 'source ordinal interval/change')
        candidates = {}
        for kind in ('facts', 'quality'):
            ref = part[kind]
            pinned_stat(G5/ref['path'], ref)
            candidates[kind] = ref
        parts.append({'part_id': part['part_id'], 'key_pin': pin, 'key_footer_cache': [offset, len(block), sha(block)],
                      'row_groups': groups, 'fact_quality_candidates': candidates})
    groups = [g for p in parts for g in p['row_groups']]
    total = sum(x[1] for group in groups for x in group['spans_by_column'])
    uncompressed = sum(x[2] for group in groups for x in group['spans_by_column'])
    require(len(groups) == 528 and cursor == accepted['rows'], 'key footer coverage')
    require(total <= 48 << 20, 'key page estimate exceeds proposed 48 MiB source budget')
    report = {'status': 'READY_EXACT_KEY_PLAN_NO_SOURCE_PAGES_READ', 'origin': 'PLAN_ONLY',
              'anchors': anchors, 'targets': target_ids, 'security_periods': 16, 'sources': 162,
              'expected_output_keys': 2592, 'a60_price_envelope_ids': 15, 'a60_fiscal_target_ids': 14,
              'g5_root': str(G5), 'key_columns': KEYS, 'column_span_schema': ['offset','compressed_bytes','uncompressed_bytes'],
              'key_schema': dict(zip(KEYS, ['G5 physical ordinal','ticker lexeme','dimension lexeme','AR filing date lexeme','report-period lexeme'])),
              'parts': parts, 'g5_key_rows': cursor, 'row_groups': len(groups), 'key_projected_compressed_bytes': total,
              'key_projected_uncompressed_bytes': uncompressed, 'footer_cache_sha256': sha(footer_pack),
              'next_key_only_cap_proposed': {'page_bytes': 48<<20, 'reference_payload_bytes': sum(p['bytes'] for p in refs),
                 'combined_key_ref_source_bytes': 64<<20, 'separate_control_and_cached_footer_bytes': 8<<20,
                 'rss_bytes': 1<<30, 'threads': 2, 'output_bytes': 16<<20, 'max_seconds': 300},
              'fact_quality_phase': {'status': 'WAIT_KEYS_THEN_EXACT_RG_FOOTERS', 'fields': 'field_map.json',
                  'selector': 'keys candidate ordinals -> separate fact and quality footer ordinal ranges; verify actual typed ordinals',
                  'sizes_are_not_exact_for_next_phase': True, 'fact_quality_body_read_authorized': False},
              'reference_inputs_for_next_release': refs,
              'read_before_release': {'financial_key_pages': 0, 'numeric_pages': 0, 'reference_bodies': 0}}
    (HERE/'key_footers.bin').write_bytes(footer_pack)
    dump(HERE/'field_map.json', {'sources': mappings, 'numeric_fields_union': union, 'G5_cards': cards,
          'fact_columns': list(CONTROL_FIELDS) + union + list(PROVENANCE),
          'G5_reader_virtual_clocks_always_null_not_physical_columns': VIRTUAL_CLOCKS,
          'quality_columns': ['parquet_physical_ordinal'] + [c for field in (*CONTROL_FIELDS,*union)
                                                            for c in (field,'domain__'+field)]})
    dump(HERE/'key_plan.json', report)
    dump(HERE/'input_ledger.json', {'pid': os.getpid(), 'started_at_utc': now, 'elapsed_seconds': time.monotonic() - start,
          'rss_bytes': resource.getrusage(resource.RUSAGE_SELF).ru_maxrss, 'arrow_threads': [pa.cpu_count(),pa.io_thread_count()],
          'arrow_version': pa.__version__, 'metadata_bytes': audit.control_bytes, 'footer_bytes': audit.footer_bytes,
          'exact_metadata_reads': audit.control, 'actual_footer_reads': audit.footers,
          'interactive_control_metadata_before_run_separate_not_fully_metered': True,
          'key_pages_read_bytes': 0, 'numeric_pages_read_bytes': 0, 'reference_body_read_bytes': 0})
    print(json.dumps({k:report[k] for k in ('status','expected_output_keys','g5_key_rows','row_groups',
          'key_projected_compressed_bytes','key_projected_uncompressed_bytes')}, ensure_ascii=False), flush=True)
    print(f'PID={os.getpid()} metadata={audit.control_bytes} footer={audit.footer_bytes}', flush=True)

if __name__ == '__main__':
    main()
