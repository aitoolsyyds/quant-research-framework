"""Build the exact recovery partition from frozen control files only."""
from pathlib import Path
from hashlib import sha256
import json
import shutil

HERE = Path(__file__).resolve().parent
NUM = HERE.parent
CTL = NUM.parents[1] / '中控/新中控接手_2026-12-01'
PREV = NUM / 'C_技术265六日固定参考边界修复_v127'
RUN = PREV / 'real_reference_v1'
EVIDENCE = NUM / 'C_技术265六日两桶固定参考真实交付_v128'
READSET = NUM / 'C_技术265六日两桶校准入口准备_v125/readset.json'
OLD_RELEASE = CTL / 'C127六日技术265两桶真实校准放行_v1.json'


def wire(item):
    return json.dumps(item, ensure_ascii=False, sort_keys=True, separators=(',', ':')).encode()


def capture(path, expected=None):
    body = path.read_bytes()
    ref = dict(path=str(path), bytes=len(body), sha256=sha256(body).hexdigest())
    if expected is not None and ref['sha256'] != expected:
        raise ValueError(f'FROZEN_CONTROL_PIN: {path}')
    return ref, json.loads(body)


def grid(target, sources):
    return sorted((d, f"SHARADAR:{target['native']}", s['source_id'], c)
                  for d in target['dates'] for s in sources for c in s['components'])


def main():
    evidence, ev = capture(EVIDENCE / 'delivery_manifest.json',
                           '3daba0e2054684c37a05a06ce819c43ed2b116bf2e374365dc2dc61dc58c822a')
    release, original = capture(OLD_RELEASE, 'c2f652299dc45725f7e31463de2f16319418fe7400afb4a807ec4ad332d1cb8b')
    readset, scope = capture(READSET, '2f607ebe12412ed2e4240faf5228d61489003893026bb2daf4ea32fa0c8ad5d0')
    ready, old_code = capture(PREV / 'CODE_READY.json', original['code_ready']['sha256'])
    _, manifest = capture(PREV / 'delivery_manifest.json', old_code['manifest']['sha256'])
    source_code = manifest['members']['calibrate.py']
    pins = {Path(p['path']): p for p in ev['owned_partial_run_members']}
    first, second = scope['expected_bucket_bounds']
    folder = RUN / 'bucket_35'
    index_ref, index = capture(folder / 'CHECKPOINTS.json', pins[folder / 'CHECKPOINTS.json']['sha256'])
    ledger_ref, ledger = capture(folder / 'cache_ledger.json', pins[folder / 'cache_ledger.json']['sha256'])
    failed = pins[RUN / 'FAILURE.json']
    retained, missing = [], []
    portions = {}
    for x, checkpoint in zip(first['targets'], index, strict=True):
        n = x['native']
        assert checkpoint['native'] == n
        manifest_ref = checkpoint['manifest']
        body_ref = pins[Path(manifest_ref['path']).with_name('window.parquet')]
        assert body_ref == dict(path=body_ref['path'], **checkpoint['body'])
        p = pins.get(folder / f'{n}.native.json.gz')
        entry = dict(native=n, contents=p, checkpoint_manifest=manifest_ref, checkpoint_body=body_ref,
                     previous_literal=pins.get(folder / f'{n}.literal.json'))
        (retained if p else missing).append(entry)
        portions[n] = grid(x, scope['sources'])
    old_ids, new_ids = ({r['native'] for r in band} for band in (retained, missing))
    old_keys = sorted(k for n in old_ids for k in portions[n])
    new_keys = sorted(k for n in new_ids for k in portions[n])
    second_keys = sorted(k for t in second['targets'] for k in grid(t, scope['sources']))
    first_keys = sorted(old_keys + new_keys)
    assert old_ids.isdisjoint(new_ids) and len(retained) == 63 and len(missing) == 11
    assert len(set(first_keys)) == len(first_keys) == first['keys'] == 91008
    assert len(set(second_keys)) == len(second_keys) == second['keys'] == 71100
    assert not set(first_keys).intersection(second_keys)
    digest = lambda rows: sha256(wire(rows)).hexdigest()
    assert digest(first_keys) == first['keys_sha256'] and digest(second_keys) == second['keys_sha256']
    retained_bytes = sum(r['contents']['bytes'] for r in retained)
    old_footprint = sum(p['bytes'] for path, p in pins.items() if path.is_relative_to(folder))
    maximum_observed = max(r['contents']['bytes'] for r in retained)
    new_prepared = [x['pin'] for x in second['parts']]
    assert len(new_prepared) == 10 and sum(p['bytes'] for p in new_prepared) == 45300050
    assert len(ledger) == 12 and sum(p['bytes'] for p in ledger) == 58690679
    assert not {p['path'] for p in ledger}.intersection(x['path'] for x in new_prepared)
    limits = scope['caps']
    draft_margin = 128 << 10
    recovered = dict(status='PUBLIC_PLAN_C127_RECOVERY_NOT_A_REAL_RELEASE', effects=False,
        bindings=dict(evidence=evidence, original_release=release, readset=readset, source_code=source_code,
                      old_checkpoint_index=index_ref, old_cache_ledger=ledger_ref, original_failure=failed),
        key_census=dict(retained=len(old_keys), missing_35=len(new_keys), first_read_44=len(second_keys),
                        total=len(first_keys)+len(second_keys), retained_sha256=digest(old_keys),
                        missing_sha256=digest(new_keys), bucket_35_sha256=digest(first_keys),
                        bucket_44_sha256=digest(second_keys)),
        retained=retained, missing=missing, first_read_44=new_prepared,
        old_budget_evidence=dict(bucket_35_bytes=old_footprint, bucket_44_bytes=0,
            combined_bytes=old_footprint+failed['bytes'], combined_before_failure_receipt=old_footprint,
            checkpoint_count=len(index), checkpoint_body_bytes=sum(i['body']['bytes'] for i in index),
            checkpoint_manifest_bytes=sum(i['manifest']['bytes'] for i in index),
            largest_result_observed_bytes=maximum_observed, retained_result_bytes=retained_bytes,
            pending_guard_margin_bytes=draft_margin, rejected_pending_exact_bytes=None,
            single_bucket_candidate_body_max_before_failure=limits['output_bytes_per_bucket']-old_footprint-draft_margin,
            combined_candidate_body_max_before_failure=limits['combined_outputs_bytes']-old_footprint-draft_margin,
            initial_disk_reserve_bytes=limits['disk_reserve_bytes'], free_at_public_planning=shutil.disk_usage(HERE).free,
            free_at_failure=None, diagnosis='SINGLE_BUCKET_BUDGET_IS_THE_SUPPORTED_DIAGNOSIS; EXACT_PENDING_AND_AT_FAILURE_FREE_NOT_TELEMETRIED'),
        proposed=dict(output_bytes_per_bucket=320<<20, combined_outputs_bytes=640<<20,
                      peak_rss_bytes=limits['peak_rss_bytes'], peak_active_arrow_bytes=limits['peak_active_arrow_bytes'],
                      disk_reserve_bytes=limits['disk_reserve_bytes'], threads=2, max_workers=1,
                      old_checkpoint_bodies_read_bytes=sum(r['checkpoint_body']['bytes'] for r in missing),
                      retained_result_body_read_bytes=retained_bytes, fresh_prepared_bytes=45300050,
                      old_prepared_reopens=0, original_source_reads=0, native_first_rows=0))
    with (HERE / 'recovery_plan.json').open('xb') as f:
        f.write(wire(recovered)+b'\n')
    print(recovered['key_census'], recovered['old_budget_evidence'], recovered['proposed'])


if __name__ == '__main__':
    main()
