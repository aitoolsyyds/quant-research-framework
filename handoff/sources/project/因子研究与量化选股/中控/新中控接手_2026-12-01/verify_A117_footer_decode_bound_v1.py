"""Bound cumulative decoded Arrow buffers from pinned footers, without value reads."""
from pathlib import Path
from hashlib import sha256
import io
import json
import struct
import pyarrow as pa
import pyarrow.parquet as pq

ROOT = Path.cwd()
CTL = ROOT / '因子研究与量化选股/中控/新中控接手_2026-12-01'
NUM = ROOT / '因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
PLAN = NUM / 'A_MONTH61桶07_2016分段恢复准备_v117/recovery_plan.json'
raw = PLAN.read_bytes()
assert sha256(raw).hexdigest() == 'b2ed5b4b05ff93878350636bf0a868c5f572dfcb543089751dfa687851a696dc'
plan = json.loads(raw)
OUT = CTL / 'A117原冻结计划逐帧解码上界中控独立复算_v1.json'
assert not OUT.exists()
metadata, receipts = {}, []
for name, record in plan['footer_only_plan_evidence'].items():
    path = Path(name)
    before = path.stat()
    assert [before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns] == record['stat']
    with path.open('rb') as handle:
        assert handle.read(4) == b'PAR1'
        handle.seek(-8, 2)
        tail = handle.read(8)
        length = struct.unpack('<I', tail[:4])[0]
        assert tail[4:] == b'PAR1' and 0 < length < min(before.st_size - 12, 32 << 20)
        handle.seek(-8 - length, 2)
        footer = handle.read(length)
    synthetic = b'PAR1' + footer + tail
    assert sha256(synthetic).hexdigest() == record['footer_sha256']
    assert path.stat() == before
    metadata[name] = pq.read_metadata(io.BytesIO(synthetic))
    receipts.append(dict(path=name, metadata_bytes=len(synthetic), footer_sha256=record['footer_sha256']))
assert sum(x['metadata_bytes'] for x in receipts) <= 32 << 20
segments, frame_count, row_count, string_columns = {}, 0, 0, 0
for segment, requests in plan['exact_prepared_frames_by_missing_part'].items():
    bound = 0
    for request in requests:
        for ref in request['frames']:
            md = metadata[ref['path']]
            group = md.row_group(ref['cache_row_group'])
            rows = group.num_rows
            assert rows == ref['rows']
            for i, field in enumerate(md.schema.to_arrow_schema()):
                validity = (rows + 7) // 8
                if pa.types.is_string(field.type):
                    stats = group.column(i).statistics
                    assert field.name == 'ticker' and stats and stats.has_min_max
                    assert stats.min_raw == stats.max_raw
                    value = stats.max_raw
                    assert len(value) < 128 and value.decode('utf-8').encode('utf-8') == value
                    # Count every row, including nulls, at the sole non-null string's length.
                    bound += 4 * (rows + 1) + rows * len(value) + validity
                    string_columns += 1
                else:
                    assert pa.types.is_integer(field.type) or pa.types.is_floating(field.type) or pa.types.is_boolean(field.type) or pa.types.is_date32(field.type) or pa.types.is_timestamp(field.type)
                    bound += (rows * field.type.bit_width + 7) // 8 + validity
            frame_count += 1
            row_count += rows
    segments[segment] = bound
assert frame_count == string_columns == 725 and row_count == 340493
decoded = sum(segments.values())
encoded = sum(v['encoded_bytes'] for v in plan['segment_io'].values())
public = len(segments) * plan['read_ceiling']['public_references_per_segment']
result = dict(status='PASS_PINNED_FOOTER_CUMULATIVE_BUFFER_BOUND_ONLY',
    plan_sha256=sha256(raw).hexdigest(), metadata_reads=receipts,
    prepared_value_body_reads=0, frame_occurrences=frame_count, row_occurrences=row_count,
    all_ticker_frame_statistics_constant=True, segment_decoded_buffer_upper=segments,
    decoded_buffer_upper=decoded, encoded_prepared_upper=encoded, public_reference_upper=public,
    combined_upper=decoded + encoded + public, original_limit=256 << 20,
    allocation_allowances_are_not_measured_bytes=True, real_execution_not_yet_verified=True,
    rss_not_proved_by_buffer_bound=True, effects=False)
assert result['combined_upper'] <= result['original_limit']
with OUT.open('x') as handle:
    json.dump(result, handle, ensure_ascii=False, indent=2)
    handle.write('\n')
print(json.dumps({k: v for k, v in result.items() if k not in ('metadata_reads', 'segment_decoded_buffer_upper')}))
