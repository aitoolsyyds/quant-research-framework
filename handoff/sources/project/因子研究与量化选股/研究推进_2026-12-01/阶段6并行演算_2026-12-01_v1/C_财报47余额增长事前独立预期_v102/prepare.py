"""Exact one-pass input adapter for the predeclared Fiscal47 independent sample."""
import gzip
import hashlib
import io
import itertools
import json
import os
import resource
import shutil
import sys
import time
from collections import Counter
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.parent.parent
AUTH = ROOT / '中控/新中控接手_2026-12-01/C102财报47余额增长846键独立预期准备放行_v1.json'
AUTH_SHA = '0cfb75bfe3c2f65b60b45bdeec5334bbfb6d8479a12e3483c3b476884204512e'
ORD = 'parquet_physical_ordinal'
BASE = ('ticker', 'dimension', 'date', 'reportperiod', 'fiscalperiod')
KEYS = ('k0', 'k1', 'k2', 'k3')
FACT = (*BASE, 'public_date', 'revision_state', 'history_use_restriction', 'row_issue_mask',
        'native_security_id', 'native_key_state', 'source_row_group', 'source_row_offset', ORD)
KEY_COLS = (ORD, *KEYS, 'd90_selection_state', 'source_key_context_equal')
ROLES = ('keys', 'report_context', 'facts', 'quality')
ALL_MONEY = tuple('assets assetsc cashneq cor depamor ebit ebitda ebt gp intangibles intexp inventory investmentsc investmentsnc liabilities liabilitiesc ncfcommon ncfdebt ncfdiv ncff ncfo opex payables ppnenet receivables revenue rnd sgna taxexp workingcapital'.split())

def require(ok, context):
    if not ok:
        raise ValueError(context)

def sha(raw):
    return hashlib.sha256(raw).hexdigest()

def pin(path):
    path = Path(path)
    raw = path.read_bytes()
    return dict(path=str(path), bytes=len(raw), sha256=sha(raw))

def control(p):
    path = Path(p['path'])
    require(path.is_absolute() and path.resolve() == path, 'CONTROL_PATH')
    raw = path.read_bytes()
    require((len(raw), sha(raw)) == (p['bytes'], p['sha256']), 'CONTROL_PIN:' + path.name)
    return json.loads(raw)

def dump(path, value):
    with Path(path).open('x', encoding='utf-8') as f:
        json.dump(value, f, ensure_ascii=False, indent=2, default=str)
        f.write('\n')

def rss():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss

def plan_and_pins():
    a = json.loads(raw_authority := AUTH.read_bytes())
    require(sha(raw_authority) == AUTH_SHA and Path(a['output_directory']) == HERE, 'AUTHORITY_BINDING')
    plan, sample, _ = (control(a[k]) for k in ('execution_plan', 'sample', 'producer_public_manifest'))
    sources = sample['sources']
    targets = {f'SHARADAR:{x}' for x in sample['native_ids']}
    require(len(sources) == len(set(sources)) == 47 and len(targets) == 18
            and sources == plan['sources'] and targets <= set(plan['targets'])
            and sample['period'] == plan['period'] == '202012'
            and sample['signal_at'] == plan['decision_at'] == '2021-01-04T21:00:01+00:00'
            and len(sources)*len(targets) == sample['required_keys'] == 846,
            'PRESPECIFIED_SAMPLE_DRIFT')
    parts = plan['prepared_reads']['parts']
    require(len(parts) == len({p['part_id'] for p in parts}) == 177, 'PART_AXIS')
    intervals = sorted(tuple(p['physical_ordinal_range']) for p in parts)
    require(all(x <= y for x, y in intervals) and all(x[1] < y[0] for x, y in itertools.pairwise(intervals)),
            'OVERLAPPING_PHYSICAL_RANGES')
    require(all(set(p['files']) == set(ROLES) for p in parts), 'PART_FILE_ROLES')
    pins = [plan['reference_snapshot'], *(p['files'][r] for p in parts for r in ROLES)]
    require(len(pins) == len({p['path'] for p in pins}) == a['prepared_objects'] == 709
            and sum(p['bytes'] for p in pins) == a['prepared_bytes_cap'] == 350760923,
            'READSET_EXACT_BOUNDARY')
    return a, plan, sample, targets, pins

class Reader:
    """One descriptor and one buffer per approved prepared object."""
    def __init__(self, pins, cap, log):
        self.pins = {p['path']: p for p in pins}
        self.cap = cap
        self.log = log
        self.opened = set()
        self.total = 0
        self.decode_bytes = 0

    def read(self, p, role):
        name = p['path']
        path = Path(name)
        n = p['bytes']
        require(self.pins.get(name) == p and name not in self.opened and self.total+n <= self.cap
                and path.resolve() == path, 'OUTSIDE_READSET_OR_REPEAT')
        with path.open('rb') as f:
            before = os.fstat(f.fileno())
            self.opened.add(name)
            self.record('STARTED', p, role)
            require(before.st_size == n, 'SOURCE_SIZE_DRIFT')
            data = f.read(n)
            after = os.fstat(f.fileno())
        self.total += len(data)
        digest = sha(data)
        self.record('RETURNED', p, role, bytes_read=len(data), observed_sha256=digest)
        fingerprint = lambda s: (s.st_size, s.st_mtime_ns, s.st_ino, s.st_dev)
        require(fingerprint(before) == fingerprint(after) == fingerprint(path.stat())
                and len(data) == n and digest == p['sha256'], 'SOURCE_PIN_DRIFT')
        return data

    def record(self, event, p, role, **facts):
        self.log.write(json.dumps(dict(event=event, role=role, **p, **facts), ensure_ascii=False) + '\n')
        self.log.flush()

    def parquet(self, p, role, columns):
        data = self.read(p, role)
        require(data[:4] == data[-4:] == b'PAR1', 'PARQUET_MAGIC:' + role)
        table = pq.ParquetFile(pa.BufferReader(data)).read(columns=columns, use_threads=False)
        require(set(table.column_names) == set(columns) and table.schema.field(ORD).type == pa.int64(),
                'PARQUET_PROJECTION:' + role)
        self.decode_bytes += table.nbytes
        return table.select(columns)

def picks(keys, lines, part, sample, origin):
    indices, evidence = [], []
    for i, (k, line) in enumerate(zip(keys, lines, strict=True)):
        e = json.loads(line)
        state = k['d90_selection_state']
        require(k[ORD] == e[ORD] and e['report_origin'] == origin+'_TYPED_PREPARED_ONLY'
                and e['actual_available_at'] is None and e['actual_published_at'] is None
                and e['qualification_asserted'] is False and e['report_catalog_complete'] is False
                and e['source_key_context_equal'] is k['source_key_context_equal']
                and e['selection_state'] == state, 'PREPARED_ROW_ALIGNMENT_OR_SCOPE')
        require(state in {'PRESERVED_ARY','PRESERVED_ARQ','PRESERVED_KEY_CONFLICT','PRESERVED_UNKNOWN_DIMENSION'},
                'PRESERVED_SELECTION_STATE')
        loc = e['source_key_locator']
        require(loc['part_id'] == part and tuple(loc[f] for f in KEYS) == tuple(k[f] for f in KEYS),
                'KEY_LOCATOR_ALIGNMENT')
        claims = e['candidate_native_states']
        require(len({r['requested_native_id'] for r in claims}) == len(claims), 'DUPLICATE_TARGET_CLAIMS')
        if e['decoded_native_id'] in sample or any(c['requested_native_id'] in sample for c in claims):
            indices.append(i)
            evidence.append(e)
    return indices, evidence

def extract_part(reader, part, fields, targets):
    f = part['files']
    keys = reader.parquet(f['keys'], 'keys', KEY_COLS)
    axis = keys[ORD].to_pylist()
    lo, hi = part['physical_ordinal_range']
    require(len(axis) == part['rows'] and axis == sorted(set(axis))
            and all(type(i) is int and lo <= i <= hi for i in axis), 'PART_ORDINAL_AXIS')
    raw = reader.read(f['report_context'], 'report_context')
    require(raw[:2] == b'\x1f\x8b', 'REPORT_CONTEXT_GZIP')
    with gzip.GzipFile(fileobj=io.BytesIO(raw)) as source:
        indices, ev = picks(keys.to_pylist(), source, part['part_id'], targets, 'REAL')
    idx = pa.array(indices, type=pa.int64())
    fact = reader.parquet(f['facts'], 'facts', (*FACT, *fields))
    require(fact[ORD].to_pylist() == axis
            and all(fact.schema.field(k).type == pa.decimal256(76,18) for k in fields), 'FACT_DECIMAL_AXIS')
    amounts = fact.take(idx).to_pylist()
    del fact
    cols = [ORD, *(a for k in (*BASE,*fields) for a in (k,'domain__'+k))]
    quality = reader.parquet(f['quality'], 'quality', cols)
    require(quality[ORD].to_pylist() == axis, 'QUALITY_AXIS')
    return zip(amounts, quality.take(idx).to_pylist(), ev, strict=True)

def stage():
    authority, plan, sample, targets, pins = plan_and_pins()
    frozen = json.loads((HERE/'CODE_READY.json').read_bytes())
    require(frozen['authority_sha256'] == AUTH_SHA and frozen['inputs'] == pins
            and frozen['sample'] == sample and all(pin(p['path']) == p for p in frozen['code_pins']),
            'SCOPE_NOT_FROZEN')
    require(shutil.disk_usage(HERE).free >= authority['reserve_bytes']+authority['output_cap'], 'DISK_RESERVE')
    # Do not overwrite the checkpoint or the exact-read ledger on any failed run.
    path = HERE / 'actual_prepared'
    path.mkdir()
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    print(f'INPUT_STARTED pid={os.getpid()} files={len(pins)} cap={authority["prepared_bytes_cap"]}', flush=True)
    started = time.monotonic()
    by_state = Counter()
    out_tmp = path / 'sample_rows.incomplete.ndjson.gz'
    ref_tmp = path / 'sample_reference.incomplete.json'
    with (path/'prepared_read_ledger.ndjson').open('x', encoding='utf8') as log:
        reader = Reader(pins, authority['prepared_bytes_cap'], log)
        full_reference = json.loads(gzip.decompress(reader.read(pins[0], 'reference_snapshot')))
        require(full_reference['origin'] == 'REFERENCE_SNAPSHOT_ONLY' and
                full_reference['qualification_asserted'] is False and
                full_reference['report_catalog_complete'] is False, 'REFERENCE_SCOPE')
        relevant = [n for n in full_reference['notices']['selected']
                    if n['snapshot_notice_native_id'] in targets]
        dump(ref_tmp, dict(calendar=full_reference['calendar'], notices=relevant))
        del full_reference
        count = 0
        with gzip.open(out_tmp, 'xt', encoding='utf8', compresslevel=5) as out:
            for i, part in enumerate(plan['prepared_reads']['parts'], 1):
                for fact,q,e in extract_part(reader, part, ALL_MONEY, targets):
                    out.write(json.dumps(dict(fact=fact, quality=q, evidence=e), ensure_ascii=False, default=str)+'\n')
                    by_state[e['selection_state']] += 1
                    count += 1
                require(rss() <= authority['rss_cap']
                        and out_tmp.stat().st_size < authority['output_cap']//2, 'STAGE_RESOURCE_LIMIT')
                if i % 40 == 0:
                    print(f'INPUT_PROGRESS parts={i}/177 selected={count} read_bytes={reader.total}', flush=True)
        require(reader.opened == set(reader.pins) and reader.total == authority['prepared_bytes_cap'],
                'INCOMPLETE_PREPARED_READ')
    rows = path/'sample_rows.ndjson.gz'
    ref = path/'sample_reference.json'
    out_tmp.rename(rows)
    ref_tmp.rename(ref)
    dump(path/'INPUT_CHECKPOINT.json', dict(origin='REAL', sample_rows=pin(rows), reference=pin(ref),
             ledger=pin(path/'prepared_read_ledger.ndjson'), unique_prepared_objects=len(reader.opened),
             encoded_bytes=reader.total, projected_arrow_bytes_cumulative=reader.decode_bytes,
             selected_report_rows=count, selected_state_counts=by_state, calendar_notices=len(relevant), numeric_fields=ALL_MONEY,
             native_pid=os.getpid(), rss_peak_bytes=rss(), threads=2,
             seconds=time.monotonic()-started, original_source_reads=0, production_result_opens=0))
    print(f'INPUT_COMPLETE pid={os.getpid()} rows={count} paid_objects={len(reader.opened)} bytes={reader.total} rss={rss()}', flush=True)

if __name__ == '__main__':
    require(sys.argv[1:] == ['--stage'], 'USAGE: prepare.py --stage')
    stage()

