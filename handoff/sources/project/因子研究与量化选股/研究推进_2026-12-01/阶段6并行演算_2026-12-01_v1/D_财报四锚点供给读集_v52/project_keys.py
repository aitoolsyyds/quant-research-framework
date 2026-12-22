"""Future single-pass reads of only frozen G5 key pages, using supplied ticker routes."""
import argparse
from collections import Counter, defaultdict
from datetime import date
import io
import json
from pathlib import Path
import os
import resource
import time

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from prepare_plan import HERE, dump, pinned_stat, require, sha

class KeyPages(io.RawIOBase):
    # Same countable Arrow PythonFile pattern as A45, plus exact span checks.
    def __init__(self, path, ledger, cap):
        self.raw = path.open('rb', buffering=0)
        self.path = str(path)
        self.ledger = ledger
        self.cap = cap
        self.spans = ()

    def readable(self):
        return True

    def seekable(self):
        return True

    def tell(self):
        return self.raw.tell()

    def seek(self, offset, whence=0):
        return self.raw.seek(offset, whence)

    def read(self, size=-1):
        start = self.tell()
        if size == 0:
            return b''
        require(size > 0 and any(start >= a and start+size <= b for a,b in self.spans),
                f'outside current key projection: {self.path}:{start}+{size}')
        require(self.ledger['bytes'] + size <= self.cap, 'key page cap exceeded before read')
        result = self.raw.read(size)
        self.ledger['bytes'] += len(result)
        self.ledger['reads'].append([self.path, start, len(result)])
        require(len(result) == size, 'short key page')
        return result

    def readinto(self, target):
        result = self.read(len(target))
        target[:len(result)] = result
        return len(result)

    def close(self):
        self.raw.close()
        super().close()

def routing(targets, packet):
    # Every row is a candidate only; no ticker-only exact native assertion.
    require(set(packet) == set(targets), 'ticker routes must retain every target')
    lookup = defaultdict(list)
    for sid, r in packet.items():
        require(r['scope'] in {'BOUND_TICKER_CANDIDATES', 'PARTIAL_TICKER_CANDIDATES', 'UNRESOLVED'}
                and isinstance(r['evidence'], str) and r['evidence'], 'unknown route basis')
        tickers = r['tickers']
        require(isinstance(tickers,list) and all(isinstance(t,str) and t and t.strip()==t for t in tickers)
                and len(set(tickers))==len(tickers), 'invalid ticker candidates')
        require(bool(tickers) == (r['scope'] != 'UNRESOLVED'), 'inconsistent ticker route scope')
        for ticker in tickers:
            lookup[ticker].append(sid)
    return {ticker: sorted(ids) for ticker,ids in lookup.items()}

def key_state(dimension, filing_lexeme, maximum_date):
    if dimension in {'ART','MRY','MRQ','MRT'}:
        return 'NON_CONSUMED_DIMENSION'
    if filing_lexeme:
        try:
            day = date.fromisoformat(filing_lexeme)
            if day.isoformat() != filing_lexeme:
                return 'UNKNOWN_KEY_CONTROL'
        except ValueError:
            return 'UNKNOWN_KEY_CONTROL'
        if day > maximum_date:
            return 'KNOWN_FUTURE_FILING_DAY'
    if dimension not in {'ARY','ARQ'} or not filing_lexeme:
        return 'UNKNOWN_KEY_CONTROL'
    return 'CANDIDATE_ARY_ARQ'

def project(plan, pack, ticker_routes, output):
    lookup = routing(plan['targets'], ticker_routes)
    require(sha(pack) == plan['footer_cache_sha256'], 'owned footer pack hash drift')
    cap = plan['next_key_only_cap_proposed']
    cutoff = max(date.fromisoformat(x['decision_date']) for x in plan['anchors'])
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    columns = plan['key_columns']
    g5 = Path(plan['g5_root'])
    audit = {'pid':os.getpid(),'bytes':0,'reads':[],'commits':[],'status':'STARTED',
             'candidate_state_counts':{},'reference_body_load_in_this_command':0}
    start = time.monotonic()
    states = Counter()
    selected_out_bytes = 0
    output.mkdir(exist_ok=False, parents=False)
    dump(output/'started.json', {'pid':os.getpid(), 'ticker_routes':ticker_routes,
         'source_timing':'candidate keys only; no identity certification or as-of fact selection'})
    try:
        for part in plan['parts']:
            path = g5/part['key_pin']['path']
            pinned_stat(path, part['key_pin'])
            offset, size, expected = part['key_footer_cache']
            cached = pack[offset:offset+size]
            require(len(cached)==size and sha(cached)==expected, 'cached footer/part mismatch')
            meta = pq.ParquetFile(pa.BufferReader(cached)).metadata
            selected, part_rows = [], 0
            with KeyPages(path, audit, cap['page_bytes']) as raw:
                parquet = pq.ParquetFile(pa.PythonFile(raw), metadata=meta, pre_buffer=False)
                for g in part['row_groups']:
                    raw.spans = [(s, s+c) for s,c,u in g['spans_by_column']]
                    t = parquet.read_row_group(g['rg'], columns=columns, use_threads=False)
                    require(t.num_rows == g['rows']
                            and t[columns[0]].to_pylist() == list(range(g['ordinal_start'], g['ordinal_start']+g['rows'])),
                            'physical ordinal drift')
                    part_rows += t.num_rows
                    filtered = t.filter(pc.is_in(t['k0'], value_set=pa.array(list(lookup), type=t['k0'].type)))
                    for row in filtered.to_pylist():
                        flag = key_state(row['k1'], row['k2'], cutoff)
                        states[flag] += 1
                        if flag in {'CANDIDATE_ARY_ARQ','UNKNOWN_KEY_CONTROL'}:
                            selected.append(dict(row, state=flag, key_rg=g['rg'],
                                                 candidate_security_ids=lookup[row['k0']]))
                    require(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss <= cap['rss_bytes']
                            and time.monotonic() - start <= cap['max_seconds'], 'key projection resource limit')
            pinned_stat(path, part['key_pin'])
            data = ''.join(json.dumps(r, ensure_ascii=False) + '\n' for r in selected).encode()
            selected_out_bytes += len(data)
            require(selected_out_bytes <= cap['output_bytes'] - (2 << 20), 'key intermediate writing limit')
            name = f'{part["part_id"]}.ndjson'
            if data:
                tmp = (output/name).with_suffix('.tmp')
                tmp.write_bytes(data)
                tmp.replace(output/name)
            audit['commits'].append(dict(part_id=part['part_id'], physical_rows=part_rows,
                selected=len(selected), file=name if data else None, bytes=len(data), sha256=sha(data)))
        audit['status'] = 'COMPLETE_KEY_CANDIDATES_ONLY'
    finally:
        audit.update(candidate_state_counts=dict(states), elapsed_seconds=time.monotonic()-start,
                     output_candidate_bytes=selected_out_bytes,
                     rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
        dump(output/'key_io.json', audit)

def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--ticker-routes', type=Path, required=True)
    ap.add_argument('--out', type=Path, required=True)
    args = ap.parse_args()
    require(args.ticker_routes.stat().st_size <= 65536, 'ticker route control too large')
    routes = json.loads(args.ticker_routes.read_bytes())
    require(args.out.resolve().parent == HERE, 'use a new independent D52 output directory')
    project(json.loads((HERE/'key_plan.json').read_bytes()), (HERE/'key_footers.bin').read_bytes(),
            routes, args.out)

if __name__ == '__main__':
    main()
