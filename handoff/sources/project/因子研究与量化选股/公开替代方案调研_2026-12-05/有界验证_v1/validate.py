"""Bounded numerical compatibility experiment; never a production/posting entry."""
from pathlib import Path
import collections, ctypes, hashlib, importlib.util, json, math, os, statistics, sys, time

H = Path(__file__).resolve().parent
ROOT = H.parents[2]
NUM = ROOT / '因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
sys.path.insert(0, str(H / 'deps'))
import numpy as np
import pyarrow.parquet as pq
import talib

def load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod

def pin(path):
    raw = path.read_bytes()
    return dict(path=str(path), bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest())

def expand(begin, values, size):
    out = np.full(size, np.nan)
    out[begin:begin + len(values)] = values
    return out

def compare(a, b, atol=1e-12, rtol=1e-10):
    a, b = np.asarray(a), np.asarray(b)
    valid = np.isfinite(a) & np.isfinite(b)
    bad = np.flatnonzero(~np.isclose(a, b, atol=atol, rtol=rtol, equal_nan=True))
    return dict(values=len(a), finite_pairs=int(valid.sum()), mismatches=len(bad),
                max_abs_diff=float(np.max(np.abs(a[valid] - b[valid]))) if valid.any() else None,
                first_mismatch_indices=bad[:8].tolist(), atol=atol, rtol=rtol)

def main():
    start = time.perf_counter()
    packet = NUM / 'A_共享价格计算组_v2/shared_OHLCV_cache_v1/OHLCV_grid_REAL.parquet'
    plan = json.loads((NUM / 'C_REAL价格265共享接入_v44/plan.json').read_text())
    assert pin(packet)['sha256'] == plan['packet']['sha256']
    old17 = load('_bounded_original17', NUM / 'A_共享价格计算组_v2/native.py')
    oldrec = load('_bounded_originalrec', NUM / 'A_OHLCV与递归组件_v3/native.py')
    stable = load('_bounded_stable_math', NUM / 'A_OHLCV与递归组件_v3/stable_project.py')
    rsi = load('_bounded_rsi_oracle', NUM / 'C_RSI真实演算_v3/numeric_reference.py')
    bindings = json.loads((NUM / 'B_递归77共享上下文_v28/bindings.json').read_text())
    oracle = rsi.PinnedRSIOracle(bindings['RSI_policy'])
    talib.set_compatibility(0)
    talib.set_unstable_period('ALL', 0)
    rows = pq.read_table(packet).to_pylist()
    by_id = collections.defaultdict(list)
    for row in rows:
        by_id[row['native_security_id']].append(row)
    cases, arrays, sample_info = [], {}, []
    for sid, rr in sorted(by_id.items()):
        rr.sort(key=lambda r: r['session_date'])
        # Preserve the full calendar. Select a contiguous clean segment, never compress gaps.
        segments, segment = [], []
        for row in rr:
            ok = (row['source_observation_present'] and row['native_key_state'] in
                  ['EXACT_SNAPSHOT_JOIN', 'EXACT_RECONCILED_SNAPSHOT_CLASS'] and
                  row['close_purpose_quality_ready'] is True and
                  type(row['field_issue_mask']) is int and not row['field_issue_mask'] & 776 and
                  row['close'] is not None and math.isfinite(row['close']) and row['close'] > 0)
            if ok:
                segment.append(row)
            elif segment:
                segments.append(segment); segment = []
        if segment:
            segments.append(segment)
        longest = max(segments, key=len)
        x = np.array([r['close'] for r in longest], dtype=np.float64)
        sample_info.append(dict(native=sid, first=str(longest[0]['session_date']),
                                last=str(longest[-1]['session_date']), bars=len(x),
                                full_grid_rows=len(rr), clean_segments=len(segments)))
        for name, period in [('SMA', 30), ('WMA', 30), ('STDDEV', 5)]:
            if name == 'SMA':
                expected = np.full(len(x), np.nan)
                expected[29:] = [stable.compute('sma', {'close': x[i-29:i+1]},
                                                {'optInTimePeriod': 30})[0] for i in range(29, len(x))]
            else:
                params = {'optInTimePeriod': period}
                if name == 'STDDEV': params['optInNbDev'] = 1
                begin, value = old17.call(name, x.tolist(), params)
                expected = expand(begin, value, len(x))
            actual = getattr(talib, name)(x, timeperiod=period)
            cases.append(dict(kind='REAL_CONTIGUOUS_FINITE', native=sid, indicator=name,
                              comparison=compare(actual, expected)))
            arrays[f'{sid}_{name}'] = actual
        # Recursive comparisons use the original declared seed, not the longest clean segment.
        seed = next(i for i,r in enumerate(rr) if str(r['session_date'].date()) == '2018-01-02')
        prefix = []
        for row in rr[seed:]:
            if not row['close_usable'] or row['close'] is None: break
            prefix.append(row['close'])
        y = np.array(prefix, dtype=np.float64)
        if len(y) < 30:
            cases.append(dict(kind='REAL_FIXED_SEED_20180102', native=sid,
                              indicator='EMA_AND_RSI', bars=len(y),
                              status='NOT_TESTABLE_MISSING_OR_SHORT_ORIGINAL_SEED_PREFIX',
                              seed_not_moved=True, missing_not_filled=True))
            continue
        begin, output = oldrec.call('TALIB::EMA', {'close': y.tolist()}, {'optInTimePeriod': 30})
        cases.append(dict(kind='REAL_FIXED_SEED_20180102', native=sid, indicator='EMA',
                          bars=len(y), comparison=compare(talib.EMA(y, timeperiod=30),
                          expand(begin, output['outReal'], len(y)))))
        actual = talib.RSI(y, timeperiod=14)
        try:
            result = oracle.compare(str(sid), y.tolist(), actual.tolist())
        except rsi.NumericMismatch as e:
            result = dict(status='MISMATCH', error=str(e))
        cases.append(dict(kind='REAL_FIXED_SEED_20180102', native=sid, indicator='RSI',
                          bars=len(y), original_oracle=result))

    # Adversarial fixtures test exactly the same contracts. No tolerance changes after results.
    for name, x in [('flat', np.full(100, 10.)), ('rising', np.arange(1., 101.)),
                    ('falling', np.arange(100., 0., -1.))]:
        try: result = oracle.compare(name, x.tolist(), talib.RSI(x, timeperiod=14).tolist())
        except rsi.NumericMismatch as e: result = dict(status='MISMATCH', error=str(e))
        cases.append(dict(kind='SYNTHETIC_EDGE', indicator='RSI', fixture=name, original_oracle=result))
    x = np.array([1e16] + [1.] * 59, dtype=np.float64)
    expected = np.full(len(x), np.nan)
    expected[29:] = [math.fsum(x[i-29:i+1])/30 for i in range(29, len(x))]
    cases.append(dict(kind='SYNTHETIC_EDGE', indicator='SMA', fixture='cancellation',
                      comparison=compare(talib.SMA(x, timeperiod=30), expected)))
    x = np.arange(1., 101.); x[40] = np.nan
    expected = np.full(len(x), np.nan)
    for i in range(29, len(x)):
        if np.isfinite(x[i-29:i+1]).all(): expected[i] = math.fsum(x[i-29:i+1])/30
    naive = talib.SMA(x, timeperiod=30)
    adapted = np.full(len(x), np.nan)
    boundaries = np.flatnonzero(np.diff(np.r_[False, np.isfinite(x), False]))
    for lo, hi in zip(boundaries[::2], boundaries[1::2]):
        if hi-lo >= 30: adapted[lo:hi] = talib.SMA(x[lo:hi], timeperiod=30)
    cases.append(dict(kind='SYNTHETIC_EDGE', indicator='SMA', fixture='gap',
                      naive=compare(naive, expected), finite_segment_adapter=compare(adapted, expected),
                      recursive_restart_allowed=False))

    # Tune both libraries with identical whole-array batching; retain endpoint mode separately.
    x = np.array([r['close'] for r in longest], dtype=np.float64)[:4096]
    def old_endpoint():
        return np.array([old17.call('WMA', x[i-29:i+1].tolist(), {'optInTimePeriod':30})[1][-1]
                         for i in range(29,len(x))])
    def old_batch(): return np.array(old17.call('WMA', x.tolist(), {'optInTimePeriod':30})[1])
    def new_batch(): return talib.WMA(x, timeperiod=30)[29:]
    methods = dict(pinned_endpoint=old_endpoint, pinned_batch=old_batch, installed_batch=new_batch)
    times = {name:[] for name in methods}
    reference = old_batch()
    correctness = {name:compare(fn(), reference) for name,fn in methods.items()}
    for repeat in range(5):
        for name in (list(methods) if repeat%2 == 0 else list(methods)[::-1]):
            at=time.perf_counter(); result=methods[name](); elapsed=time.perf_counter()-at
            assert np.isfinite(result).all() and len(result)==len(reference)
            times[name].append(elapsed)
    np.savez_compressed(H/'SAMPLE_VALUES.npz', **arrays)
    result=dict(status='BOUNDED_VALIDATION_COMPLETE_NOT_GLOBAL_ACCEPTANCE',
                installed_python_version=talib.__version__, native_version=str(talib.__ta_version__),
                sample=sample_info, cases=cases,
                benchmark=dict(indicator='WMA30', input_bars=len(x), repetitions=5,
                               correctness=correctness,
                               scope='pure arithmetic and input/output conversion; excludes production lineage/certificates/transactions',
                               timings={k:dict(seconds=v, median_seconds=statistics.median(v),
                                               min_seconds=min(v), max_seconds=max(v)) for k,v in times.items()},
                               endpoint_native_calls=len(x)-29, batch_native_calls=1),
                inputs=[pin(packet),pin(NUM/'A_共享价格计算组_v2/native.py'),
                        pin(NUM/'A_共享价格计算组_v2/source_reference.dylib'),
                        pin(NUM/'A_OHLCV与递归组件_v3/native.py'),
                        pin(NUM/'A_OHLCV与递归组件_v3/source_reference.dylib')],
                wall_seconds_including_import_excluded=time.perf_counter()-start,
                model_calls_inside_validation=0, formal_credit=0, full_scope_complete=False,
                efficacy=False, production_resumed=False)
    (H/'RESULT.json').write_text(json.dumps(result, ensure_ascii=False, indent=2)+'\n')
    print(json.dumps({k:result[k] for k in ['status','installed_python_version','native_version',
                                          'wall_seconds_including_import_excluded']},ensure_ascii=False))
    print('cases',[(c.get('native',c.get('fixture')),c['indicator'],c.get('comparison',c.get('original_oracle',c.get('naive'))))for c in cases])
    print('benchmark',result['benchmark'])

if __name__ == '__main__': main()
