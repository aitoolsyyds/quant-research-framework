"""Benchmark reusing already validated canonical bytes on six completed blocks."""
from datetime import datetime
from hashlib import sha256
import json
from pathlib import Path
from statistics import median
import sys
from time import perf_counter


OUTPUT = Path(__file__).resolve().parent
sys.path.insert(0, str(OUTPUT.parents[1] / 'wave8'))
import launch

native = 192451
run = launch.configure(native)
original = launch.E.g.bound('adapter', run)
_, entry, WireBook, base, request, _, _, _ = original.basis(native)
_, codec, _, _ = base.runtime(request)
folder = run / 'runs' / str(native) / str(native)
block_pins = launch.prior.read(folder / 'READY.json')['blocks'][:6]
window_pin = launch.prior.pin(folder / 'coordinate_window.parquet')
window = codec.Window(codec.table_from_pin(window_pin, 'window', 16 << 20))
accepted = launch.prior.read(run / 'READBACK.json')
assert accepted['record']['native'] == native and accepted['structure_differences'] == 0


class ReuseVerifiedWire(WireBook):
    def import_assets(self, rows):
        if self.pending:
            raise ValueError('ASSET_IMPORT_WITH_PENDING')
        for row in rows:
            kind, raw, reference = row['kind'], row['wire'], row['id']
            value = json.loads(raw)
            exact = sha256(kind.encode() + b'\0' + raw).hexdigest()
            if reference != exact or reference in self.items or raw != self.codec.wire(value):
                raise ValueError('ASSET_CONTENT_AND_UNIQUE_ID')
            self.items[reference] = (kind, raw)
            if type(value) is list:
                self.groups.setdefault((kind, self.stamp(kind, value)), []).append(reference)


def replay(book_type):
    book = book_type(codec)
    proof = []
    for ref in block_pins:
        path = Path(ref['path'])
        assert launch.prior.pin(path) == ref
        commit = launch.prior.read(path)
        keys, states = entry.read_committed(codec, commit, path.parent, book, window, absorb=True)
        proof.append((len(keys), commit['canonical'], states))
    return proof, book


reference, baseline = replay(WireBook)
assert sum(item[0] for item in reference) == 7584
timings = {'frozen': [], 'candidate': []}
for index in range(5):
    cases = [('frozen', WireBook), ('candidate', ReuseVerifiedWire)]
    if index % 2:
        cases.reverse()
    for label, book in cases:
        start = perf_counter()
        actual, imported = replay(book)
        timings[label].append(perf_counter() - start)
        assert actual == reference
        assert imported.items == baseline.items and imported.groups == baseline.groups
        assert imported.pending == baseline.pending == []

try:
    proposed = ReuseVerifiedWire(codec)
    proposed.import_assets([dict(kind='seed', id='0'*64, wire=b'{}')])
except ValueError as error:
    assert str(error) == 'ASSET_CONTENT_AND_UNIQUE_ID'
else:
    raise AssertionError('Invalid canonical asset accepted')

result = dict(status='PASS_ISOLATED_IMPORT_WIRE_COMPARISON', at=datetime.now().astimezone().isoformat(),
              dataset_native=native, committed_block_pins=block_pins, decoded_keys=7584,
              canonical_hashes_equal=True, imported_dict_and_prefix_groups_equal=True,
              invalid_asset_rejected=True, alternating_repetitions=5, values_seconds=timings,
              medians_seconds={name:median(values) for name,values in timings.items()},
              bound_scope='Read and decode, including exact pin and canonical row verification of the six completed blocks',
              upstream_new_formula_runs=0, candidate_applied_to_frozen_runtime=False,
              measured_end_to_end_new_production=False)
out = OUTPUT / 'WIRE_REUSE_BENCHMARK.json'
with out.open('x') as stream:
    json.dump(result, stream, ensure_ascii=False, indent=2)
assert json.loads(out.read_bytes()) == result
print(json.dumps(result['medians_seconds']))
