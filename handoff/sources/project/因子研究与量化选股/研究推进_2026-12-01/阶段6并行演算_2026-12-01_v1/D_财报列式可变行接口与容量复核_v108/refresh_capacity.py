"""Refresh the D107 capacity scenarios using receipts and filesystem stat."""

from collections import Counter
from datetime import datetime, timezone
from fractions import Fraction
import hashlib
import json
from math import ceil
from pathlib import Path
import shutil

HERE = Path(__file__).resolve().parent
BASE = HERE.parent
CTL = BASE.parent.parent / '中控' / '新中控接手_2026-12-01'
D107 = BASE / 'D_财报共享依赖列式存储校准_v107'
A103 = BASE / 'A_MONTH61桶01与02实际执行包装准备_v102' / 'runs' / 'a103_b01_b02_2010_2025'
C100 = BASE / 'C_递归77双路读取入口修复_v100'


def read(path):
    raw = path.read_bytes()
    return json.loads(raw), {'path': str(path), 'bytes': len(raw), 'sha256': hashlib.sha256(raw).hexdigest()}


def write(path, data):
    with path.open('x') as output:
        json.dump(data, output, indent=2, ensure_ascii=False)
        output.write('\n')


def monthly():
    scope, scope_pin = read(CTL / '当前正式样本计算批次.json')
    wave, wave_pin = read(CTL / 'A103月度61桶01与02全16年实际演算放行索引_v1.json')
    planned = {(f"{x['bucket']:02d}_{x['year']}"): x for x in wave['releases']}
    assert len(planned) == 32
    produced_keys = []
    output_pins = {}
    completed = []
    for job, release in sorted(planned.items()):
        path = A103 / ('job_' + job) / 'production_result.json'
        if not path.exists():
            continue
        r, pin = read(path)
        b, = r['batches']
        assert b['job_id'] == job and b['actual_keys'] == release['keys']
        assert b['native_exit'] == 0 and b['exact_planned_keys']
        assert sum(x['keys'] for x in b['commits']) == b['actual_keys']
        assert sum(x['bytes'] for x in b['output_pins']) == b['output_pinned_bytes']
        for f in b['output_pins']:
            p = Path(f['path'])
            assert p.stat().st_size == f['bytes']
            assert output_pins.setdefault(p, f['bytes']) == f['bytes']
        completed.append(dict(job=job, keys=b['actual_keys'], result=pin))
        produced_keys.append(b['actual_keys'])
    produced = sum(produced_keys)
    remaining = wave['keys'] - produced
    assert sum(x['keys'] for x in planned.values()) == wave['keys'] and produced and remaining >= 0

    prior, prior_pin = read(CTL / 'A98首波最后六年B104及32年全部中控限定验收_v1.json')
    assert prior['status'] == 'PASS_KEY_STRUCTURE_AND_PRESPECIFIED_ARITHMETIC_ONLY'
    baseline_accepted = prior['cumulative_after']
    verified = []
    for root_receipt in CTL.glob('A103月度61*独验中控限定验收_v1.json'):
        r, pin = read(root_receipt)
        assert r['status'] == 'PASS_KEY_STRUCTURE_AND_PRESPECIFIED_ARITHMETIC_ONLY'
        verified.append(dict(before=r['cumulative_before'], after=r['cumulative_after'],
                             jobs=r['jobs'], keys=r['keys'], receipt=pin))
    total_accepted = baseline_accepted
    accepted_jobs = set()
    for r in sorted(verified, key=lambda item: item['before']):
        assert r['before'] == total_accepted
        assert not accepted_jobs.intersection(r['jobs'])
        assert sum(planned[job]['keys'] for job in r['jobs']) == r['keys']
        assert r['after'] == total_accepted + r['keys']
        total_accepted = r['after']
        accepted_jobs.update(r['jobs'])
    assert accepted_jobs <= {r['job'] for r in completed}
    produced_not_accepted = produced - sum(planned[job]['keys'] for job in accepted_jobs)
    all_scope_keys = scope['monthly_production_scope']['keys']
    all_remaining = all_scope_keys - total_accepted - produced_not_accepted
    assert all_remaining == all_scope_keys - baseline_accepted - produced and all_remaining >= remaining
    size = sum(output_pins.values())
    density = Fraction(size, produced)
    return dict(scope=scope_pin, released_wave=wave_pin, released_keys=wave['keys'], released_jobs=len(planned),
                completed_jobs=completed, produced_keys=produced, already_present_bytes=size,
                already_present_unique_paths=len(output_pins), verified_root_receipts=verified,
                pre_A103_baseline_receipt=prior_pin, baseline_accepted_keys=baseline_accepted,
                stale_master_index_accepted_keys=scope['MONTH61_current_root_accepted']['keys'],
                total_current_accepted_keys=total_accepted,
                produced_pending_arithmetic_acceptance_keys=produced_not_accepted,
                pending_released_jobs=sorted(set(planned)-{r['job'] for r in completed}),
                pending_released_keys=remaining, all_month61_keys=all_scope_keys,
                pending_full_month61_keys=all_remaining,
                observed_bytes_per_key=float(density),
                remaining_released_bytes_linear=ceil(density*remaining),
                remaining_full_month61_bytes_linear=ceil(density*all_remaining))


def recursive():
    control = C100 / 'current_progress.json'
    for _ in range(3):
        r, start = read(control)
        bins = Counter()
        inodes = set()
        for f in (C100 / 'buckets').rglob('*'):
            if f.is_symlink() or not f.is_file():
                continue
            try:
                st = f.stat()
            except FileNotFoundError:
                continue
            key = (st.st_dev, st.st_ino)
            if key in inodes:
                continue
            inodes.add(key)
            if 'pending' in f.name:
                kind = 'in_flight'
            elif f.name.endswith('.jsonl.gz') and f.name.removesuffix('.jsonl.gz').isdigit():
                kind = 'native_encoded_output'
            elif f.suffix in ('.parquet', '.npy', '.npz', '.gz'):
                kind = 'other_payload'
            else:
                kind = 'metadata_or_logs'
            bins[kind] += st.st_size
        _, end = read(control)
        if start == end:
            break
    observed = r['observed']['keys']
    target = sum(b['keys_expected'] for b in r['buckets'])
    size = sum(bins.values())
    assert 0 < observed <= target and len(r['buckets']) == 63
    return dict(monitor_start=start, monitor_end=end, monitor_stable=start==end, monitor_utc=r['at_utc'],
                lane_states=r['state'], observed_keys=observed, target_keys=target,
                pending_released_keys=target-observed, already_present_files=len(inodes),
                stat_bytes_by_kind=bins, already_present_bytes=size, observed_bytes_per_key=size/observed,
                remaining_released_bytes_linear=ceil(Fraction(size,observed)*(target-observed)),
                scope='C100 released 63-bucket single output date 2020-12-31 only')


def main():
    out, out_pin = read(D107/'candidate_output_index.json')
    prev, prior_pin = read(D107/'capacity_result.json')
    assert len(out['files']) == 448 and len(out['bucket_commits']) == 64
    tables = sum(f['bytes'] for f in out['files'])
    commits = sum(f['bytes'] for f in out['bucket_commits'])
    assert (tables, commits, tables+commits) == (43671853, 173897, out['bundle_bytes'])
    assert out['keys'] == prev['calibration_keys'] == 419580
    density = Fraction(tables+commits, out['keys'])
    fiscal = ceil(density*(prev['full_2010_2025_keys']-out['keys']))
    a103 = monthly()
    c100 = recursive()
    free = shutil.disk_usage(HERE).free
    reserve = prev['reserve_bytes']
    temp = prev['trial_temp_allowance_bytes']
    fiscal_only = free-reserve-temp-fiscal
    with_released = fiscal_only-a103['remaining_released_bytes_linear']-c100['remaining_released_bytes_linear']
    with_full_month61 = fiscal_only-a103['remaining_full_month61_bytes_linear']-c100['remaining_released_bytes_linear']
    write(HERE/'capacity_refresh.json',dict(status='ONE_MONTH_LINEAR_STORAGE_SCENARIOS', timestamp_utc=datetime.now(timezone.utc).isoformat(),
          previous_capacity=prior_pin, candidate_index=out_pin, measured_candidate_table_bytes=tables,
          measured_candidate_commit_bytes=commits, measured_candidate_bundle_bytes=tables+commits,
          measured_fiscal_bytes_per_key=float(density), fiscal_full_scope_keys=prev['full_2010_2025_keys'],
          fiscal_additional_if_202012_reused_bytes=fiscal, currently_available_bytes=free,
          disk_reserve_bytes=reserve, planning_temp_allowance_bytes=temp,
          margin_fiscal_only_bytes=fiscal_only, margin_fiscal_and_released_A103_C100_bytes=with_released,
          margin_fiscal_and_all_remaining_MONTH61_plus_released_C100_bytes=with_full_month61,
          A103=a103, C100=c100, real_payload_reads=0,
          caveats=['Existing output bytes are already in current free space and are not charged again.',
                   'The all-MONTH61 scenario includes unreleased work; only A103/C100 released remainder is used in the active scenario.',
                   'C100 includes in-flight and non-output files in stat density; active run progress may change after this snapshot.',
                   'Same-period compression density and overlap need validation before extrapolated production is authorized.']))
    print('D108_CAPACITY',free,fiscal,a103['remaining_released_bytes_linear'],
          c100['remaining_released_bytes_linear'],with_released,with_full_month61)


if __name__ == '__main__':
    main()
