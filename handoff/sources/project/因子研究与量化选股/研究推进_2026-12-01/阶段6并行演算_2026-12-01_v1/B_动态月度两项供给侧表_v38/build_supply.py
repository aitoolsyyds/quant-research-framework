"""One authorized C47 monthly readset acquisition; typed callback export only."""
from pathlib import Path
from collections import Counter
import csv
import gc
import gzip
import hashlib
import importlib.util
import inspect
import io
import json
import os
import resource
import sys
import time
import traceback
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from sidecar_reader import load as load_supply

H = Path(__file__).resolve().parent
N = H.parent
C = N / 'C_REAL动态截面34接入_v47'
START = time.monotonic()
pa.set_cpu_count(2)
pa.set_io_thread_count(2)


def module(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    value = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(value)
    return value


sink = module('B38_output', N / 'B_阶段6统一调用_v18/output_handling.py').OutputRoot(H, 32 * 1024**2)


class Meter:
    def __init__(self, refs):
        self.refs = refs
        self.allowed = {r['path']: r for r in refs}
        self.reads = []
        self.seen = set()
        self.bytes = 0
        self.native = None
        self.checkpoints = []

    def read(self, path):
        path = str(path)
        pin = self.allowed[path]
        if path in self.seen or self.bytes + pin['bytes'] > 64 * 1024**2:
            raise ValueError('SINGLE_ACQUISITION_AND_SOURCE_CAP')
        self.seen.add(path)
        with Path(path).open('rb') as f:
            raw = f.read(pin['bytes'] + 1)
        self.bytes += len(raw)
        actual = hashlib.sha256(raw).hexdigest()
        self.reads.append(dict(path=path, bytes=len(raw), sha256=actual, opens=1))
        if len(raw) != pin['bytes'] or actual != pin['sha256']:
            raise ValueError('SOURCE_PIN_DRIFT:' + path)
        if path.endswith('security_index.csv'):
            rows = list(csv.DictReader(io.StringIO(raw.decode())))
            rows = [r for r in rows if int(r['permaticker']) in set(self.native)]
            out = io.StringIO()
            w = csv.DictWriter(out, fieldnames=['permaticker', 'source_min_date'])
            w.writeheader()
            w.writerows({k: r[k] for k in w.fieldnames} for r in rows)
            self.save('security_index_selected.csv.gz', gzip.compress(out.getvalue().encode(), mtime=0))
        elif path.endswith('.gz'):
            self.save('calendar.csv.gz', raw)
        return raw

    def save(self, name, raw):
        sink.write_bytes('input_checkpoint/' + name, raw)
        self.checkpoints.append(dict(relative_path='input_checkpoint/' + name, bytes=len(raw),
                                     sha256=hashlib.sha256(raw).hexdigest()))

    def table(self, path, columns=None):
        raw = self.read(path)
        table = pq.ParquetFile(pa.BufferReader(raw)).read(columns=columns, use_threads=True)
        self.reads[-1].update(decoded_rows=len(table), columns=table.column_names)
        if Path(path).name == 'decision_202012_20210104_eligible.parquet':
            self.native = table['permaticker'].to_pylist()
            selected = table
            name = 'target.parquet'
        elif Path(path).name.startswith('bucket_'):
            selected = table.filter(pc.is_in(table['permaticker'], value_set=pa.array(self.native, pa.int64())))
            name = Path(path).name
        else:
            selected = table
            name = 'volume.parquet'
        out = pa.BufferOutputStream()
        pq.write_table(selected, out, compression='zstd')
        self.save(name, out.getvalue().to_pybytes())
        return table


def pinned_loader(preflight):
    # Only public loader/runtime definitions. Never instantiate Runtime (which loads factor kernels).
    for pin in preflight['public_pins']:
        if not Path(pin['path']).is_relative_to(C):
            # A49 dependency_gaps is a mutable planning reference, not a runtime dependency.
            continue
        raw = Path(pin['path']).read_bytes()
        if len(raw) != pin['bytes'] or hashlib.sha256(raw).hexdigest() != pin['sha256']:
            raise ValueError('PUBLIC_BINDING_DRIFT')
    old = sys.modules.get('runtime')
    try:
        runtime = module('_B38_C47_runtime', C / 'runtime.py')
        sys.modules['runtime'] = runtime
        return module('_B38_C47_loaders', C / 'loaders.py')
    finally:
        if old is None:
            sys.modules.pop('runtime', None)
        else:
            sys.modules['runtime'] = old


def export(ctx, meter):
    leaf = inspect.getclosurevars(ctx.leaf_provider).nonlocals
    cnt = inspect.getclosurevars(ctx.count_provider).nonlocals
    cells = []
    for i, pid in enumerate(ctx.ids):
        for t, month in enumerate(ctx.cal):
            pval, pstate, pat, ploc = ctx.leaf_provider(pid, t, 'price_index')
            vval, vstate, vat, vloc = ctx.leaf_provider(pid, t, 'monthly_volume')
            present = (i, t) in leaf['volstate']
            cells.append(dict(native_id=pid, month_index=t, period_id=month['period_id'],
                              price_value=pval, price_state=pstate, price_callback_clock=pat,
                              price_source_ordinal=ploc[0],
                              volume_value=vval, volume_state=vstate, volume_callback_clock=vat,
                              volume_record_present=present,
                              volume_known=leaf['volstate'].get((i, t)),
                              volume_locator_month=vloc[0] if present else None,
                              volume_status=vloc[1] if present else None,
                              volume_raw_dependency_clock=leaf['volclock'].get((i, t)),
                              actual_published_at=None))
    counts = []
    for pid in ctx.ids:
        low, up, at, loc = ctx.count_provider(pid, 37)
        counts.append(dict(native_id=pid, observed_count_lower=low, observed_count_upper=up,
                           lower_callback_clock=at,
                           lower_source_ordinal=loc['lower_locator'][0] if loc['lower_locator'] else None,
                           upper_source_min_date=loc['upper_source_date'], actual_published_at=None))
    artifacts = {}
    for name, rows in [('monthly_cells.parquet', cells), ('native_counts.parquet', counts)]:
        # Explicit types for nullable clocks/flags; all actual publication timestamps remain NULL.
        table = pa.Table.from_pylist(rows)
        table = table.set_column(table.schema.get_field_index('actual_published_at'),
                                 'actual_published_at', pa.nulls(len(table), pa.timestamp('ns', tz='UTC')))
        for field in ['price_callback_clock', 'volume_callback_clock', 'volume_raw_dependency_clock', 'lower_callback_clock']:
            if field in table.column_names:
                values = [__import__('datetime').datetime.fromisoformat(v) if v else None for v in table[field].to_pylist()]
                table = table.set_column(table.schema.get_field_index(field), field,
                                         pa.array(values, pa.timestamp('ns', tz='UTC')))
        out = pa.BufferOutputStream()
        pq.write_table(table, out, compression='zstd')
        raw = out.getvalue().to_pybytes()
        sink.write_bytes(name, raw)
        artifacts[name] = dict(bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest())
    common = dict(origin='REAL', version='C47_MONTHLY_CALLBACK_SUPPLY_SIDECAR_V38',
                  native_axis=ctx.ids, calendar=ctx.cal, pools=ctx.dto['pools'],
                  schedule=ctx.schedules['202012'], source_refs=ctx.input_refs, snapshots=ctx.snapshots,
                  security_index_pin=cnt['idxpin'],
                  scope='Fixed C47 202012 monthly input restoration only; no factor values',
                  source_snapshot_id='sharadar-full-history-2026-12-01-fixed-snapshot')
    raw = (json.dumps(common, ensure_ascii=False, separators=(',', ':')) + '\n').encode()
    sink.write_bytes('monthly_common_context.json', raw)
    artifacts['monthly_common_context.json'] = dict(bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest())
    sink.write_json('supply_manifest.json', dict(artifacts=artifacts))


def normalized(value):
    if isinstance(value, __import__('datetime').datetime):
        return value.isoformat(timespec='seconds')
    if isinstance(value, dict):
        return {k: normalized(v) for k, v in value.items()}
    if isinstance(value, (tuple, list)):
        return [normalized(v) for v in value]
    return value


def main():
    if (H / 'STARTED.json').exists():
        raise ValueError('PRESERVE_RUN_NO_AUTOMATIC_SOURCE_REOPEN')
    pre = json.loads((H / 'readset_verified.json').read_bytes())
    assert json.loads((H / 'public_checks.json').read_bytes())['status'] == 'PASS_ARTIFICIAL_BEFORE_SOURCE'
    loader = pinned_loader(pre)
    meter = Meter(pre['source_readset'])
    sink.write_json('STARTED.json', dict(PID=os.getpid(), source_body_reads=0))
    try:
        ctx, summary, arrays = loader.monthly(meter)
        assert len(meter.reads) == 68 and meter.bytes == 60360265
        sink.write_json('input_checkpoint_manifest.json', dict(files=meter.checkpoints))
        export(ctx, meter)
        restored = load_supply(H)
        checks = Counter()
        for pid in ctx.ids:
            for t in range(38):
                for field in ['price_index', 'monthly_volume']:
                    assert normalized(ctx.leaf_provider(pid, t, field)) == normalized(restored.leaf(pid, t, field)), (pid, t, field)
                    checks['all_leaf_value_state_clock_locator'] += 1
                assert normalized(ctx.count_provider(pid, t)) == normalized(restored.count(pid, t)), (pid, t, 'count')
                checks['all_count_lower_upper_clock_locator'] += 1
        # Test attachment without executing a factor; original callbacks remain for comparison above.
        restored.bind(ctx)
        checks['exact_context_bind'] += 1
        assert [dict(path=r['path'], sha256=r['sha256']) for r in pre['source_readset']] == ctx.input_refs
        checks['all_common_source_refs'] += 1
        state_counts = Counter(r['volume_state'] for r in restored.cells.values())
        sink.write_json('result.json', dict(status='READY_WAIT_CONTROLLER', PID=os.getpid(), actual_exit=0,
                                            seconds=time.monotonic()-START, peak_RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                                            source_bytes=meter.bytes, reads=meter.reads, checkpoints=meter.checkpoints,
                                            checks=checks, loader_summary=summary, volume_state_counts=state_counts,
                                            native_count=len(ctx.ids), cells=len(restored.cells), factor_calls=0,
                                            new_math_count=0, original_source_reads=0, threads=2))
        print(json.dumps(dict(status='READY_WAIT_CONTROLLER', PID=os.getpid(), actual_exit=0, source_bytes=meter.bytes,
                              checks=checks, own_output_bytes=sink.used())))
    except BaseException:
        sink.write_json('failure.json', dict(PID=os.getpid(), actual_exit=1, reads=meter.reads, bytes=meter.bytes,
                                             error=traceback.format_exc(), preserve_checkpoints=True))
        raise


if __name__ == '__main__':
    main()
