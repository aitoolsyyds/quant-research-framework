"""Verify the completed carrier and prepared-read ledger without reopening inputs."""
from collections import Counter, defaultdict
from datetime import datetime
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import resource
import sqlite3
import sys
import zlib

HERE = Path(__file__).resolve().parent
OWNED = HERE.parent / 'C_财报共享载体失败回执修复_v114' / 'real_558_carrier_v1'
ORDINAL = 'parquet_physical_ordinal'
CONTROL_HASHES = {
    'carrier_read_plan.json': '1802e31ee3fe184f34936453a2105c12f1700549706160b5d64d2da2fb21be2b',
    'monthly_sample_schedule.json': '6b5c39989141b7fa1a4292e2bb15b2d0b9088b629d521c10ebd990d0187bee7a',
    'execution_plan.json': 'e5928385e04eb1459b2c5163b2c7f73c6b5fda0c5c98e39b5ac2c0dcd5c20372',
}
FIELDS = (
    'assets assetsc cashneq cor depamor ebit ebitda ebt gp intangibles intexp inventory '
    'investmentsc investmentsnc liabilities liabilitiesc ncfcommon ncfdebt ncfdiv ncff ncfo '
    'opex payables ppnenet receivables revenue rnd sgna taxexp workingcapital'
).split()


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def pin(path):
    with path.open('rb') as handle:
        return dict(path=str(path), bytes=path.stat().st_size,
                    sha256=hashlib.file_digest(handle, 'sha256').hexdigest())


def read_small(path, expected=None):
    data = path.read_bytes()
    actual = dict(path=str(path), bytes=len(data), sha256=hashlib.sha256(data).hexdigest())
    require(expected is None or actual == expected, f'{path.name}: pin mismatch')
    return data, actual


def controls(ready):
    pins = {Path(x['path']).name: x for x in ready['parent_control']['pins']}
    out = {}
    for name, digest in CONTROL_HASHES.items():
        desc = pins[name]
        require(desc['sha256'] == digest, name)
        out[name] = json.loads(read_small(Path(desc['path']), desc)[0])
    return out


def reconcile_ledger(ledger, source_plan, started):
    roles = ('keys', 'report_context', 'facts', 'quality')
    expected = {f['path']: (role, f) for part in source_plan['prepared_reads']['parts']
                for role in roles for f in [part['files'][role]]}
    snapshot = source_plan['reference_snapshot']
    expected[snapshot['path']] = ('reference_snapshot', snapshot)
    require(len(expected) == 709 and started['snapshot_id'] == snapshot['sha256'], 'prepared plan size/snapshot')
    require({x['path']: x for x in started['prepared_pins']} ==
            {path: data for path, (_, data) in expected.items()}, 'prepared plan pins')
    started_paths = set()
    returned_paths = set()
    returned_bytes = 0
    for line in ledger.splitlines():
        event = json.loads(line)
        path = event['path']
        role, desc = expected[path]
        require(role == event['role'] and all(event[k] == v for k, v in desc.items()), 'ledger planned pin')
        if event['event'] == 'STARTED':
            require(path not in started_paths, 'repeated source start')
            started_paths.add(path)
        else:
            require(event['event'] == 'RETURNED' and path in started_paths and path not in returned_paths,
                    'unexpected source return')
            require((event['bytes_read'], event['observed_sha256']) == (desc['bytes'], desc['sha256']),
                    'source return metadata')
            returned_paths.add(path)
            returned_bytes += event['bytes_read']
    require(started_paths == returned_paths == set(expected), 'prepared ledger coverage')
    return dict(unique_started=len(started_paths), unique_returned=len(returned_paths), bytes=returned_bytes)


def scan(db, ready, source_plan, targets):
    require(db.execute('PRAGMA quick_check').fetchall() == [('ok',)], 'SQLite integrity')
    require(db.execute('PRAGMA foreign_key_check').fetchall() == [], 'SQLite dangling records')
    ranges = {part['part_id']: part['physical_ordinal_range'] for part in source_plan['prepared_reads']['parts']}
    observed = set()
    indices = defaultdict(list)
    part_rows = Counter()
    part_chunks = Counter()
    selections = Counter()
    quality_types = Counter()
    quality_codes = Counter()
    availability = Counter()
    logical_bytes = 0
    cells = Counter()
    total_postings = 0
    for chunk, part, digest, length, raw_size, payload in db.execute(
            'SELECT id,part,raw_sha,nrows,raw_bytes,payload FROM chunks ORDER BY id'):
        require(0 < raw_size <= 512 * 1024, f'chunk size {chunk}')
        codec = zlib.decompressobj()
        raw = codec.decompress(payload, raw_size + 1)
        require(codec.eof and not codec.unused_data and len(raw) == raw_size and
                hashlib.sha256(raw).hexdigest() == digest and raw.endswith(b'\n'), f'chunk body {chunk}')
        lines = raw.splitlines()
        physical = db.execute('SELECT part,ordinal,row_in_chunk FROM physical WHERE chunk=? '
                              'ORDER BY row_in_chunk', (chunk,)).fetchall()
        posting = {native for native, in db.execute('SELECT native FROM postings WHERE chunk=?', (chunk,))}
        require(len(lines) == length == len(physical) and posting and posting <= targets, 'chunk dimensions')
        total_postings += len(posting)
        part_chunks[part] += 1
        logical_bytes += raw_size
        lo, hi = ranges[part]
        for index, (line, physical_ref) in enumerate(zip(lines, physical, strict=True)):
            entry = json.loads(line)
            fact, quality, evidence = (entry[k] for k in ('fact', 'quality', 'evidence'))
            row_part, ordinal, position = physical_ref
            require(row_part == part and position == index and lo <= ordinal <= hi and ordinal not in observed,
                    f'physical index {chunk}/{index}')
            require(all(type(row[ORDINAL]) is int and row[ORDINAL] == ordinal
                        for row in (fact, quality, evidence)), 'physical lane ordinals')
            loc = evidence['source_key_locator']
            require((loc['part_id'], loc['physical_ordinal']) == (part, ordinal)
                    and all(type(loc[k]) is int and loc[k] >= 0 for k in ('key_row_group', 'key_row_offset'))
                    and all(type(row[k]) is int and row[k] >= 0 for row in (evidence, fact)
                            for k in ('source_row_group', 'source_row_offset')), 'source locator')
            require(evidence['actual_available_at'] is None and evidence['actual_published_at'] is None
                    and evidence['report_origin'] == 'REAL_TYPED_PREPARED_ONLY'
                    and evidence['report_catalog_complete'] is False and evidence['qualification_asserted'] is False,
                    'actual clock/conditional contract')
            modeled = evidence['research_assumed_available_at']
            require(modeled is None or datetime.fromisoformat(modeled).utcoffset() is not None, 'assumed clock')
            availability['assumption_present' if modeled else 'assumption_missing'] += 1
            claims = [item['requested_native_id'] for item in evidence['candidate_native_states']]
            require(len(set(claims)) == len(claims), 'candidate uniqueness')
            selected = targets.intersection((*claims, evidence['decoded_native_id']))
            require(selected == posting, 'native postings vs stored identity evidence')
            require(evidence['selection_state'] in {'PRESERVED_ARY', 'PRESERVED_ARQ',
                    'PRESERVED_KEY_CONFLICT', 'PRESERVED_UNKNOWN_DIMENSION'}, 'version selection state')
            selections[evidence['selection_state']] += 1
            for field in FIELDS:
                v, q, domain = fact[field], quality[field], quality['domain__' + field]
                require(v is None or isinstance(v, str) and Decimal(v).is_finite(), 'monetary Decimal wire')
                require(type(q) is int and q >= 0 and type(domain) is int and domain >= 0, 'quality/domain wire')
                cells['null' if v is None else 'finite_decimal'] += 1
                quality_types[str((q == 0, domain == 0))] += 1
                quality_codes[str((q, domain))] += 1
            observed.add(ordinal)
            part_rows[part] += 1
            for native in selected:
                indices[native].append((ordinal, part))
    actual = {part: (rows, chunks) for part, rows, chunks in db.execute('SELECT * FROM part_receipts')}
    require(actual == {part: (part_rows[part], part_chunks[part]) for part in ranges}, 'part receipt ledger')
    require(db.execute('SELECT count(*) FROM physical').fetchone()[0] == len(observed) == ready['physical_rows']
            and db.execute('SELECT count(*) FROM postings').fetchone()[0] == total_postings == ready['chunk_postings']
            and len(indices) == ready['represented_natives'], 'global physical/index census')
    require(ready['counts'] == dict(chunks=sum(part_chunks.values()), rows=len(observed),
                                  logical_bytes=logical_bytes, parts=len(actual)), 'ready census')
    counts = {}
    for native in sorted(targets):
        rows = list(db.execute('SELECT x.ordinal,x.part FROM postings AS p JOIN physical AS x ON p.chunk=x.chunk '
                               'WHERE p.native=? ORDER BY x.ordinal,x.part', (native,)))
        require(rows == sorted(indices.get(native, [])) and all(a[0] < b[0] for a, b in zip(rows, rows[1:])),
                f'native index original order {native}')
        counts[native] = len(rows)
    return dict(physical_rows=len(observed), chunks=sum(part_chunks.values()), postings=total_postings,
                logical_chunk_bytes=logical_bytes, partitions=len(actual), native_counts=counts,
                selection_states=selections, quality_cells=cells, quality_type_census=quality_types,
                quality_domain_codes=quality_codes, modeled_clocks=availability)


def main():
    raw, ready_pin = read_small(OWNED / 'CARRIER_READY.json')
    ready = json.loads(raw)
    started_raw, started_pin = read_small(OWNED / 'STARTED.json')
    started = json.loads(started_raw)
    require((ready['status'], ready['origin'], ready['format'], ready['pid']) ==
            ('CARRIER_READY', 'REAL', 'C113_PHYSICAL_FISCAL_VERSION_CHUNKS_V2', 69056)
            and ready['format'] == started['version'] and ready['pid'] == started['pid']
            and ready['snapshot_id'] == started['snapshot_id'] and ready['fields'] == FIELDS, 'ready identity')
    require((ready['raw_table_reads'], ready['production_answer_reads'], ready['formula_calls'], ready['effects'])
            == (0, 0, 0, False), 'producer scope evidence')
    cfg = controls(ready)
    plan = cfg['carrier_read_plan.json']
    months = cfg['monthly_sample_schedule.json']['months']
    source_plan = cfg['execution_plan.json']
    targets = set(ready['targets'])
    require(ready['targets'] == started['targets'] ==
            sorted(f'SHARADAR:{n}' for n in plan['union_native_ids']) and len(targets) == 558, 'sample axis')
    require({f'SHARADAR:{n}' for m in months for n in m['sample_native_ids']} == targets
            and len({m['period'] for m in months}) == len(months) == 192, 'schedule union')
    for role, name in [('body', 'carrier.sqlite'), ('reference', 'sample_reference.json'),
                       ('ledger', 'prepared_read_ledger.jsonl')]:
        require(Path(ready[role]['path']) == OWNED / name, f'{role} path')
    require(pin(OWNED / 'carrier.sqlite') == ready['body'], 'SQLite file pin')
    ledger, _ = read_small(OWNED / 'prepared_read_ledger.jsonl', ready['ledger'])
    ledger_result = reconcile_ledger(ledger, source_plan, started)
    require(ledger_result['unique_returned'] == ready['prepared_objects'] == plan['body']['objects']
            and ledger_result['bytes'] == ready['prepared_bytes'] == plan['body']['exact_encoded_bytes'],
            'prepared planned total')
    ref_raw, _ = read_small(OWNED / 'sample_reference.json', ready['reference'])
    ref = json.loads(ref_raw)
    dates = [row[0] for row in ref['calendar']]
    require(dates == sorted(set(dates)), 'reference calendar order')
    notice_ids = set()
    for notice in ref['notices']:
        ids = set(notice.get('candidate_security_ids', ())) | {notice['snapshot_notice_native_id']}
        require(bool(ids & targets), 'retained notice target association')
        notice_ids.update(ids)
    with sqlite3.connect((OWNED / 'carrier.sqlite').as_uri() + '?mode=ro&immutable=1', uri=True) as db:
        result = scan(db, ready, source_plan, targets)
    absent = []
    for native, count in result['native_counts'].items():
        if count == 0:
            native_id = int(native.split(':')[1])
            absent.append(dict(native=native, physical_rows=0, notice_present=native in notice_ids,
                               schedule=[dict(period=m['period'], score=m['score']) for m in months
                                         if native_id in m['sample_native_ids']]))
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    peak *= 1 if sys.platform == 'darwin' else 1024
    require(peak <= 2 << 30 and ready['peak_rss'] <= 2 << 30, 'RSS budget')
    owned_pins = [ready_pin, started_pin, ready['body'], ready['reference'], ready['ledger']]
    require(sum(x['bytes'] for x in owned_pins) < 128 << 20, 'owned output budget')
    report = dict(status='PASS', verifier_pid=os.getpid(), verifier_peak_rss_bytes=peak,
                  producer_peak_rss_bytes=ready['peak_rss'], verified_owned_output_bytes=sum(x['bytes'] for x in owned_pins),
                  producer_pid=ready['pid'], ready_pin=ready_pin, result_members=owned_pins,
                  ledger=ledger_result, outputs=result, absent_native_evidence=absent,
                  reference_sessions=len(dates), reference_notices=len(ref['notices']),
                  prepared_payload_reopens=0, raw_table_reads=0, formula_calls=0, effects=False)
    (HERE / 'readback_result.json').open('x', encoding='utf-8').write(
        json.dumps(report, ensure_ascii=False, sort_keys=True, indent=2) + '\n')
    print(f'C115_READBACK_DONE pid={os.getpid()} rows={result["physical_rows"]} '
          f'natives={len(targets)} absent={len(absent)} inputs={ledger_result["unique_returned"]}', flush=True)


if __name__ == '__main__':
    main()
