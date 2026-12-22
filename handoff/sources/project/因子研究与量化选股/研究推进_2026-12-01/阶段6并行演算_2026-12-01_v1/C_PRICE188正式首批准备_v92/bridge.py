"""Single-day finite-only boundary over B56's prepared native evaluator."""
from contextlib import nullcontext
from datetime import date, datetime, timedelta

DAY = '2020-12-31'
READY = '2021-01-04T21:00:00+00:00'
SCORE = '2021-01-04T21:00:01+00:00'
PROFILE = 'C92_PRICE188_XNAS_DAY_20201231_DELAYED_QUAL_V1'


def calculate(api, native_id, calendar, observed, opens, provenance, authorized_ids, source_ids, *, origin):
    if api.origin != origin or provenance.get('origin') != origin:
        raise ValueError('NATIVE_ORIGIN_MISMATCH')
    if native_id not in authorized_ids:
        raise ValueError('NOT_IN_EXACT_ENDPOINT_POOL')
    registry = tuple(s for s in api.engine.sources if s not in api.engine.seeds)
    if len(registry) != 188 or tuple(source_ids) != registry:
        raise ValueError('EXACT_FINITE_REGISTRY')
    if (not calendar or calendar[-1]['date'] != DAY
            or datetime.fromisoformat(calendar[-1]['ready_at']) != datetime.fromisoformat(READY)
            or datetime.fromisoformat(SCORE) != datetime.fromisoformat(READY) + timedelta(seconds=1)
            or any(type(x) is not date or x.isoformat()>DAY for x in observed)
            or any(key[1].isoformat()>DAY for key in opens)):
        raise ValueError('EXACT_OBSERVATION_AND_DECISION_CLOCKS')
    prepared = api.prepare(native_id, calendar, observed, opens, provenance=provenance)
    sid = f'SHARADAR:{native_id}'
    schedule = [dict(period_id=DAY, observation_endpoint=DAY, signal_at=SCORE, output_ids=[sid])]
    scope = api.engine.bind(prepared, schedule, registry)
    # B56 calculate imposes the frozen four-anchor pilot's membership and
    # 265-source gate. This separate scope uses the same prepared engine.
    with getattr(api.mod, 'LOCK', nullcontext()):
        rows = api.engine.calculate(prepared, scope)
    if any(row['origin'] != origin or row['security_id'] != sid for row in rows):
        raise ValueError('NATIVE_EMISSION_IDENTITY_MISMATCH')
    for row in rows:
        row.update(output_schedule_profile=PROFILE, score_frequency='one_daily_observation_endpoint',
                   actual_published_at=None, actual_available_at=None,
                   native_security_id=native_id)
    return rows


def cache_rows(rows, native_id, windows, api, *, origin):
    """Adapt already decoded, full-frame verified rows. Preserve original leaves."""
    import math

    fields = ('high', 'low', 'close', 'closeadj', 'closeunadj', 'volume')
    masks = dict(open=897, high=898, low=900, close=776, closeadj=800, closeunadj=832, volume=784)
    expected_masks = getattr(api, 'cache_masks', masks)
    prefix = 'A61_REAL' if origin == 'REAL' else 'SYNTHETIC_A61'
    sid = f'SHARADAR:{native_id}'
    obs, ops = {}, {}
    for row in rows:
        d = row['date']
        if (type(d) is not date or row['native_security_id']!=native_id or row['source_namespace_id']!=1
                or row['published_at'] is not None or row['available_at'] is not None
                or not windows[0]<=d.isoformat()<=windows[1]):
            raise ValueError('EXACT_NATIVE_BASE_FRAME_AND_WINDOW')
        if d in obs:
            raise ValueError('DUPLICATE_NATIVE_DATE')
        original = tuple(row[f] for f in ('original_row_group','original_row_offset','source_row_id'))
        if any(type(v) is not int or v<0 for v in original):
            raise ValueError('EXACT_ORIGINAL_LOCATORS')
        mask = row['field_issue_mask']
        if type(mask) is not int or mask<0:
            raise ValueError('EXACT_FIELD_MASK')
        vals, quality, nulls = {}, {}, []
        for f in (*fields,'open'):
            v = row[f]
            usable = v is not None and math.isfinite(v) and (v>=0 if f=='volume' else v>0)
            if row[f+'_purpose_quality_ready'] is not ((mask&expected_masks[f])==0):
                raise ValueError('EXACT_CACHE_FIELD_MASK:'+f)
            if row[f+'_domain_ready'] is not (None if v is None else usable):
                raise ValueError('EXACT_DOMAIN_POLICY:'+f)
            if f=='open':
                # B56 needs real Arrow NULL distinguished from NaN/wrong domain.
                ops[(native_id,d,original[-1])] = v
            else:
                quality[f] = row[f+'_purpose_quality_ready'] and (v is None or math.isfinite(v))
                vals[f] = v if v is not None and math.isfinite(v) else None
                if v is None:
                    nulls.append(f)
        at = row['assumed_available_at']
        obs[d] = dict(origin=origin,security_id=sid,date=d.isoformat(),present=True,
                      values=vals,quality=quality,observed_null=nulls,field_issue_mask=mask,
                      assumed_available_at=None if at is None else at.isoformat(),
                      actual_published_at=None,actual_available_at=None,
                      locator=prefix+':P:'+':'.join(map(str,original)))
    return obs, ops


def load_bucket(batch, read_once, frame_digest):
    """Read pinned cache parts with the caller's metered open-once reader."""
    from collections import defaultdict
    import hashlib
    import pyarrow as pa
    import pyarrow.parquet as pq

    targets = {r['native']:r for r in batch['targets']}
    observations = defaultdict(list)
    keys, seen = set(), set()
    for part in batch['parts']:
        pin = part['pin']
        if pin['path'] in seen:
            raise ValueError('REPEATED_CACHE_PART')
        seen.add(pin['path'])
        data = read_once(pin)
        if len(data)!=pin['bytes'] or hashlib.sha256(data).hexdigest()!=pin['sha256']:
            raise ValueError('CACHE_PART_PIN_MISMATCH')
        pf = pq.ParquetFile(pa.BufferReader(data),pre_buffer=False)
        for frame in sorted(part['frames'],key=lambda item:item['cache_rg']):
            t = targets[frame['native']]
            k = frame['source_group'],frame['cache_rg']
            if k in keys or list(k) not in t['frames']:
                raise ValueError('UNBOUND_OR_REPEATED_FRAME')
            keys.add(k)
            table = pf.read_row_group(frame['cache_rg'], use_threads=False)
            if (len(table)!=frame['rows'] or table['native_security_id'].null_count
                    or set(table['native_security_id'].to_pylist())!={frame['native']}
                    or frame_digest(table)!=frame['frame_hash']):
                raise ValueError('CACHE_FRAME_HASH_OR_AXIS_MISMATCH')
            import pyarrow.compute as pc
            date_col=table['date']
            wanted=pc.and_(pc.greater_equal(date_col,date.fromisoformat(t['start'])),
                           pc.less_equal(date_col,date.fromisoformat(t['end'])))
            observations[frame['native']].extend(table.filter(wanted).to_pylist())
        pf.close()
        del pf,data
    if keys != {tuple(k) for t in targets.values() for k in t['frames']}:
        raise ValueError('MISSING_PLANNED_FRAME')
    return {native: observations[native] for native in targets}
