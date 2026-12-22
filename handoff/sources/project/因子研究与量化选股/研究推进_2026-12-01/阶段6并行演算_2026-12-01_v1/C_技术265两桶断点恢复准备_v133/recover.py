"""Recover C127 with frozen C127 math and no second open of the 35 cache parts."""
import argparse
from collections import Counter
import json
import os
from pathlib import Path
import shutil

from plan import CTL, HERE, OLD_RELEASE, READSET, RUN, capture, grid


def require(predicate, reason):
    if not predicate:
        raise ValueError(reason)


def keys_for(rows):
    return [(r['period_id'], r['security_id'], r['source_id'], r['component_id']) for r in rows]


def exact_rows(base, rows, target, scope, clocks):
    actual = keys_for(rows)
    require(actual == grid(target, scope['sources']), 'EXACT_NATIVE_GRID_AND_ORDER')
    base.validate_rows(rows, scope, {})
    require(all(r['history_profile'] == base.FIXED and r['origin'] == 'REAL'
                and r['native_security_id'] == target['native']
                and r['signal_available_at'] == clocks[r['period_id']]['score_at']
                and r['qualification_asof_at'] == clocks[r['period_id']]['qualification_asof_at']
                and r['actual_available_at'] is None and r['actual_published_at'] is None
                for r in rows), 'EXACT_FIXED_REFERENCE_METADATA')
    return actual


def metered_read(base, ref, ledger, category):
    require(all(x['path'] != ref['path'] for x in ledger), 'ONE_OPEN_PER_PIN')
    event = dict(category=category, path=ref['path'], requested_bytes=ref['bytes'],
                 returned=False, bytes=0, pin_verified=False)
    ledger.append(event)
    path = Path(ref['path'])
    require(path.resolve() == path and path.stat().st_size == ref['bytes'], 'EXACT_INPUT_STAT')
    with path.open('rb') as stream:
        buf = stream.read(ref['bytes']+1)
    event.update(returned=True, bytes=len(buf))
    require(len(buf) == ref['bytes'] and base.hash_bytes(buf) == ref['sha256'], 'EXACT_INPUT_PAYLOAD_PIN')
    event['pin_verified'] = True
    return buf


def ensure_room(base, out, folder, caps, historical, pending):
    held = historical if folder is not None and folder.name == 'bucket_35' else 0
    bucket = held+base.footprint(folder) if folder is not None else 0
    combined = historical+base.footprint(out)
    free = shutil.disk_usage(out).free
    diag = dict(bucket=folder.name if folder else None, pending_bytes=pending, bucket_bytes=bucket, combined_bytes=combined,
                free_bytes=free, bound_bucket_bytes=caps['output_bytes_per_bucket'],
                bound_combined_bytes=caps['combined_outputs_bytes'], reserve_bytes=caps['disk_reserve_bytes'])
    require((folder is None or bucket+pending <= caps['output_bytes_per_bucket'])
            and combined+pending <= caps['combined_outputs_bytes']
            and free >= caps['disk_reserve_bytes']+pending, 'RECOVERY_OUTPUT_BUDGET '+json.dumps(diag))


def old_checkpoint(base, mod, item, binding, ledger):
    m = json.loads(metered_read(base, item['checkpoint_manifest'], ledger, 'owned_35_checkpoint_control'))
    ref = item['checkpoint_body']
    n = item['native']
    directory = RUN/'bucket_35/native_checkpoints'/str(n)
    require(Path(ref['path']) == directory/'window.parquet' and
            Path(item['checkpoint_manifest']['path']) == directory/'window_manifest.json' and
            m['binding'] == binding and m['parquet'] == {k:ref[k] for k in ('bytes', 'sha256')}
            and [x['native'] for x in m['natives']] == [n], 'OWNED_35_CHECKPOINT_IDENTITY')
    body = metered_read(base, ref, ledger, 'owned_35_checkpoint_body')
    return mod.verify(body, m)[n]


def publish_commit(base, folder, bound, files, keys, states, cache, budget):
    require(len(keys) == len(set(keys)) == bound['keys'] and sum(states.values()) == len(keys)
            and base.hash_bytes(base.wire(sorted(keys))) == bound['keys_sha256']
            and set(files) == {t['native'] for t in bound['targets']}, 'EXACT_BUCKET_RECOVERY_UNION')
    raw = base.wire(dict(keys=len(keys), states=states, files=[files[t['native']] for t in bound['targets']],
                         role=base.FIXED, keys_sha256=bound['keys_sha256'], cache_objects=cache))
    budget(len(raw))
    return base.put(folder/'COMMIT.json', raw)


def publish_ready(base, out, commits, keys, budget, release):
    expected = [str(out/f'bucket_{number}'/'COMMIT.json') for number in (35, 44)]
    require([r['path'] for r in commits] == expected and keys == 162108, 'EXACT_FINAL_TWO_BUCKET_CENSUS')
    raw = base.wire(dict(profile=base.FIXED, commits=commits, keys=keys, source_reads=0, native_first_rows=0,
                         effects=False, peak_rss=base.peak_rss(), pid=os.getpid(), recovery_release=release))
    budget(len(raw))
    return base.put(out/'READY.json', raw)


def main():
    import pyarrow as pa
    from types import ModuleType

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--release', type=Path, required=True)
    parser.add_argument('--release-sha256', required=True)
    args = parser.parse_args()
    require(args.release.is_absolute() and args.release.parent == CTL and args.release.resolve() == args.release,
            'ACTUAL_CONTROLLER_RELEASE_PATH')
    release, approved = capture(args.release, args.release_sha256)
    plan_ref, plan = capture(HERE/'recovery_plan.json')
    require(approved['status'] == 'ROOT_RELEASED_C133_FIXED_REFERENCE_RECOVERY'
            and approved['recovery_plan'] == plan_ref and approved['effects'] is False
            and approved['native_first_enabled'] is False
            and approved['caps'] == plan['proposed'] and approved['keys'] == plan['key_census']['total'] == 162108,
            'EXACT_PROSPECTIVE_RELEASE')
    code_ref, code = capture(HERE/'CODE_READY.json')
    require(approved['code_ready'] == code_ref and code['recovery_plan'] == plan_ref, 'EXACT_EXECUTABLE_RELEASE')
    _, own_code = capture(HERE/'delivery_manifest.json', code['manifest']['sha256'])
    from hashlib import sha256
    for name in ('recover.py', 'plan.py'):
        p = HERE/name
        raw = p.read_bytes()
        require(own_code['members'][name] == dict(path=str(p), bytes=len(raw), sha256=sha256(raw).hexdigest()),
                'EXECUTED_WRAPPER_PIN')
    c = plan['bindings']
    old_ref, original = capture(OLD_RELEASE, c['original_release']['sha256'])
    readset_ref, scope = capture(READSET, c['readset']['sha256'])
    require(old_ref == c['original_release'] and readset_ref == c['readset'] == original['readset'],
            'UNCHANGED_REFERENCE_READSET')
    p = Path(c['source_code']['path'])
    raw = p.read_bytes()
    require(p.resolve() == p and len(raw) == c['source_code']['bytes']
            and sha256(raw).hexdigest() == c['source_code']['sha256'], 'EXACT_C127_CODE_PIN')
    base = ModuleType('_c127_original_math')
    base.__file__ = str(p)
    exec(compile(raw, str(p), 'exec'), vars(base))
    out = HERE/'real_fixed_reference_recovery_v1'
    require(approved['out'] == str(out) and out.resolve() == out and not out.exists(), 'EXCLUSIVE_RECOVERY_RUN')
    cap = approved['caps']
    historical = plan['old_budget_evidence']['bucket_35_bytes']
    require(shutil.disk_usage(HERE).free >= cap['disk_reserve_bytes']+cap['combined_outputs_bytes']-historical,
            'PROSPECTIVE_PHYSICAL_FREE_SPACE')
    out.mkdir()
    ledger, commits = [], []
    print(f'C133_START pid={os.getpid()}', flush=True)

    def work():
        pa.set_cpu_count(cap['threads'])
        pa.set_io_thread_count(cap['threads'])
        mods = {name:base.frozen_module(ref, '_c133_'+name) for name,ref in scope['upstream_code'].items()}
        calendar = base.as_sessions(base.read(scope['calendar']))
        clocks = {x['observation_session']:x for x in scope['adopted_price_days']}
        api = mods['b56'].NativeAPI(mods['b56'].REAL)
        sources = [s['source_id'] for s in scope['sources']]
        require(set(sources) == set(api.engine.sources) and len(sources) == 265, 'ACTUAL_SOURCE_REGISTRY')
        old_index = base.obj(c['old_checkpoint_index'])
        old_cache = base.obj(c['old_cache_ledger'])
        failure = base.obj(c['original_failure'])
        orig = {x['native']: x for x in old_index}
        require(failure['ledger'] == old_cache and not failure['commits'] and len(orig) == len(old_index) == 74
                and all(x['checkpoint_manifest'] == orig[x['native']]['manifest']
                        and set(orig[x['native']]['body'].items()) <= set(x['checkpoint_body'].items())
                        for x in plan['retained'] + plan['missing']), 'ORIGINAL_FAILED_RUN_BINDING')
        total = 0
        for bound in scope['expected_bucket_bounds']:
            number = bound['bucket']
            h = out/f'bucket_{number}'
            h.mkdir()
            budget = lambda n:ensure_room(base, out, h, cap, historical, n)
            binding = dict(release=old_ref, readset=readset_ref, bucket=number,
                           inputs=[p['pin'] for p in bound['parts']])
            targets = {t['native']:t for t in bound['targets']}
            files, all_keys, states = {}, [], Counter()
            cached = {}
            if number == 35:
                before = len(ledger)
                for rec in plan['retained']:
                    n, ref = rec['native'], rec['contents']
                    require(Path(ref['path']) == RUN/'bucket_35'/f'{n}.native.json.gz', 'OLD_OUTPUT_PATH')
                    buf = metered_read(base, ref, ledger, 'retained_35_result_body')
                    rows = list(base.decode_rows(buf))
                    keys = exact_rows(base, rows, targets[n], scope, clocks)
                    digest = sha256()
                    for r in rows:
                        digest.update(base.wire(r)+b'\n')
                    files[n] = dict(**ref, canonical_sha256=digest.hexdigest(), keys=len(keys))
                    all_keys.extend(keys)
                    states.update(r['status'] for r in rows)
                    require(base.peak_rss() <= cap['peak_rss_bytes'], 'RETAINED_OUTPUT_RSS')
                require(len(ledger)-before == 63
                        and sum(x['bytes'] for x in ledger[before:]) == cap['retained_result_body_read_bytes']
                        and len(all_keys) == plan['key_census']['retained']
                        and base.hash_bytes(base.wire(sorted(all_keys))) == plan['key_census']['retained_sha256'],
                        'RETAINED_35_EXACT_GRID_AND_READS')
                del rows, buf
                checkpoint_index = c['old_checkpoint_index']
                historical_cache = old_cache
                missing = {x['native']:x for x in plan['missing']}
            else:
                require(number == 44 and binding['inputs'] == plan['first_read_44'], 'ONLY_FIRST_READ_BUCKET_44')
                before = len(ledger)

                def frame(table):
                    require(pa.total_allocated_bytes() <= cap['peak_active_arrow_bytes'], 'ACTIVE_ARROW_LIMIT')
                    return mods['frame'].frame_digest(table)

                cached = mods['bridge'].load_bucket(bound, lambda ref:metered_read(base, ref, ledger, 'first_44_prepared'), frame)
                historical_cache = [{k:x[k] for k in ('path','bytes','returned','pin_verified')} for x in ledger[before:]]
                require(len(historical_cache) == 10 and sum(x['bytes'] for x in historical_cache)
                        == cap['fresh_prepared_bytes'] and base.peak_rss() <= cap['peak_rss_bytes'], 'FIRST_44_PREPARED_BUDGET')
                base.put(h/'cache_ledger.json', base.wire(historical_cache))
                owned = h/'native_checkpoints'
                owned.mkdir()
                index = []
                for n in targets:
                    budget((12<<20)+(256<<10))
                    dest = owned/str(n)
                    dest.mkdir()
                    child = mods['checkpoint'].save(dest, {n:cached[n]}, binding)
                    index.append(dict(native=n, manifest=base.pin(dest/'window_manifest.json'), body=child['parquet']))
                    require(base.peak_rss() <= cap['peak_rss_bytes']
                            and pa.total_allocated_bytes() <= cap['peak_active_arrow_bytes'], 'CHECKPOINT_RESOURCE_BUDGET')
                checkpoint_index = base.put(h/'CHECKPOINTS.json', base.wire(index))
                missing = targets
            require(set(files).isdisjoint(missing) and set(files)|set(missing) == set(targets),
                    'DISJOINT_RESUMED_NATIVE_PARTITION')
            controls = {Path(x['path']).name:x for x in bound['controls']}
            for n in missing:
                target = targets[n]
                require(target['start'] == base.STC_SEED and target['end'] == target['dates'][-1]
                        and all(d in clocks for d in target['dates']), 'EXACT_NATIVE_PREFIX_SCOPE')
                native_rows = (old_checkpoint(base, mods['checkpoint'], missing[n], binding, ledger)
                               if number == 35 else cached.pop(n))
                require(pa.total_allocated_bytes() <= cap['peak_active_arrow_bytes'], 'CHECKPOINT_ARROW_LIMIT')
                cases = base.independent(scope, n, target['dates'], native_rows, calendar, clocks, mods['oracle'])
                if cases:
                    previous = missing[n].get('previous_literal') if number == 35 else None
                    if previous:
                        require(json.loads(metered_read(base, previous, ledger, 'original_literal')) == cases,
                                'RETAIN_EXACT_ORIGINAL_LITERAL')
                    else:
                        literal = base.wire(cases)
                        budget(len(literal))
                        base.put(h/f'{n}.literal.json', literal)
                obs, opens = mods['bridge'].cache_rows(native_rows, n, (target['start'], target['end']), api, origin=api.origin)
                provenance = dict(origin=api.origin, snapshot='B54_REAL_C125_D77_FIXED', calendar_id='B54_REAL_XNAS_C125',
                                  open_projection_sha=readset_ref['sha256'],
                                  base_supply_sha=controls['INPUT_COMPLETE.json']['sha256'])
                rows = base.calculate(api, n, target['dates'], calendar, clocks, obs, opens, provenance, sources)
                base.validate_rows(rows, scope, cases)
                keys = exact_rows(base, rows, target, scope, clocks)
                coded, canonical = base.encode_rows(rows)
                budget(len(coded)+(128<<10))
                require(base.peak_rss() <= cap['peak_rss_bytes'], 'REAL_COMPUTE_RSS')
                files[n] = dict(**base.put(h/f'{n}.native.json.gz', coded), canonical_sha256=canonical, keys=len(keys))
                all_keys.extend(keys)
                states.update(r['status'] for r in rows)
                del rows, coded, native_rows, obs, opens
            if number == 35:
                used = [x for x in ledger if x['category'] == 'owned_35_checkpoint_body']
                require(len(used) == 11 and sum(x['bytes'] for x in used) == cap['old_checkpoint_bodies_read_bytes'],
                        'BUCKET_35_READ_ONLY_11_OWNED_CHECKPOINT_BODIES')
            lane_reads = [x for x in ledger if x['category'] == 'first_44_prepared' or number == 35]
            meta = base.wire(dict(checkpoints=checkpoint_index, original_binding=binding, physical_reads=lane_reads))
            budget(len(meta))
            base.put(h/'RECOVERY_INPUTS.json', meta)
            commits.append(publish_commit(base, h, bound, files, all_keys, states, historical_cache, budget))
            total += len(all_keys)
            print(f'C133_BUCKET_DONE {number} keys={len(all_keys)}', flush=True)
        publish_ready(base, out, commits, total, lambda n:ensure_room(base, out, None, cap, historical, n), release)
        print(f'C133_DONE pid={os.getpid()} keys={total}', flush=True)

    base.run_with_receipt(out, work, ledger, commits)


if __name__ == '__main__':
    main()
