"""Public preparation and root-released yearly invocation of the existing C116 oracle."""
import argparse
from contextlib import closing
import fcntl
import json
import os
from pathlib import Path
import shutil
import sys
from types import ModuleType
import hashlib

HERE = Path(__file__).resolve().parent
NUM = HERE.parent
C116 = NUM / 'C_财报162逐年独立预期入口_v116'
CTL = NUM.parents[1] / '中控/新中控接手_2026-12-01'
C117 = NUM / 'C_财报首两月真实独立预期_v117'
BASE = C116 / 'year_oracle.py'
BASE_SHA = '85f6f7d86670c020b8f8473250afe3bcf575d65c4e40f27a24e11c52b1f66f8c'
C117_SHA = '5c52ee06001369d41aac8866ce1af58ca38aab3881eb0b38afe614bc01255c44'
RESERVED = {'201001', '201002', '201003', '202012'}
DECEMBER = (
    ('A_ARY_ONLY', 'B_财报28完整月池事前独立预期_v96', '8561cdb53144ee4411d8a12dbab0a292e0d83bd93281917a76fceec29e524209', 28, 'expected_rows'),
    ('B_OSAP_MIXED_QUARTER', 'B_财报8季度重叠优先级修复复验_v107', 'e1a4c8d76ed7050ec550c4eefe0b40e6a52878ad902a8ab3075354ebc54caee1', 8, 'expected_rows'),
    ('C_JKP_BALANCE_AND_GROWTH', 'C_财报47余额增长事前独立预期_v102', '364f252f2336b0ed052c1e653461acf3b7c3f947b07d3fe122c97f29b22bfd1c', 47, 'result'),
    ('D_JKP_STRICT4Q_FLOW', 'C_财报75严格四季流量事前独立预期_v104', '62ab403750a4324d941905c2ba4701cb999f8dcf70430e3eaf246d850387e679', 75, 'expected_rows'),
    ('E_JKP_STRICT4Q_STATISTICS', 'C_财报4统计事前独立预期_v105', '0df0d403d17c84ab6b01d1be2f2eb0a97e8eb3edbff28282c23162de5c0314e9', 4, 'expected_rows'),
)
DECEMBER_SAMPLE_RELEASES = {
    'C': ('C102财报47余额增长846键独立预期准备放行_v1.json', '0cfb75bfe3c2f65b60b45bdeec5334bbfb6d8479a12e3483c3b476884204512e'),
    'D': ('C104财报75共1350键独立预期准备放行_v1.json', '8b10fb185388477968dc75f41011cb6f418e5acf6c9cdd6f41038cbd587f6ae9'),
    'E': ('C105财报4统计72键独立预期准备放行_v1.json', 'c2e7b7a97fa41442d331ee3d40a969f7ee80ceaa8421fd6db84b6e29c5003738'),
}


def need(ok, label):
    if not ok:
        raise ValueError(label)


def pinned(path, expected):
    raw = path.read_bytes()
    desc = dict(path=str(path), bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest())
    need(expected in (desc, desc['sha256']), f'pin drift: {path.name}')
    return desc, raw


def base():
    _, data = pinned(BASE, BASE_SHA)
    engine = ModuleType('_c118_c116')
    engine.__file__ = str(BASE)
    sys.modules[engine.__name__] = engine
    exec(compile(data, str(BASE), 'exec'), vars(engine))
    return engine


def published_reuse(engine, historical, schedule, cards):
    scopes = engine.month_specs(schedule, cards, ('201001', '201002', '201003'))
    jan_pin, jan_raw = pinned(engine.JAN_READY, engine.PUBLIC[engine.JAN_READY])
    jan = engine.check_january(scopes['201001'], json.loads(jan_raw))
    first_pin, first_raw = pinned(C117/'delivery_manifest.json', C117_SHA)
    first = json.loads(first_raw)
    expected_ready_path = C116/'real_first_two_months_v1/READY.json'
    need(Path(first['ready']['path']) == expected_ready_path, 'C117 readiness path')
    first_ready_pin, first_ready_raw = pinned(expected_ready_path, first['ready'])
    first_ready = json.loads(first_ready_raw)
    need(first_ready['origin'] == 'REAL' and first_ready['effects'] is False
         and set(first_ready['months']) == {'201002','201003'} and first['keys'] == 5832, 'C117 reused months')
    reuse = {
        '201001': dict(keys=2916, decision_at=scopes['201001']['cutoff'],
                       ready=jan_pin, bodies=[jan]),
    }
    for period in ('201002', '201003'):
        item = first_ready['months'][period]
        scope = scopes[period]
        need(item['decision_at'] == scope['cutoff'] and item['keys'] == 2916 and
             item['expected_key_sha256'] == engine.key_digest(scope['keys']) and
             item['expected_rows'] == first['months'][period]['expected_rows'], 'C117 axes')
        reuse[period] = dict(keys=item['keys'], decision_at=item['decision_at'], ready=first_ready_pin,
                             bodies=[item['expected_rows']], delivery=first_pin)
    december = engine.month_specs(schedule, cards, ('202012',))['202012']
    groups = []
    for group, folder, digest, count, payload in DECEMBER:
        p, b = pinned(NUM/folder/'EXPECTED_READY.json', digest)
        item = json.loads(b)
        names = {card['source_id'] for card in cards if card['group'] == group}
        need(names == set(item.get('by_source', item.get('source_states'))) and len(names) == count
             and item['source_count'] == count and item.get('keys', item.get('actual_keys')) == count*18,
             '202012 source group')
        if 'prespecification' in item:
            desc = item['prespecification']
            pp, pre = pinned(Path(desc['path']), desc)
            pre = json.loads(pre)
            ids = {str(n).removeprefix('SHARADAR:') for n in
                   pre.get('sample_native_ids', pre.get('native_ids', []))}
            need(ids == {x.split(':')[1] for x in december['natives']}
                 and pre['period'] == '202012' and pre['signal_at'] == december['cutoff'], '202012 old prespecification')
        else:
            pp = None
            need(item['period'] == '202012' and item['decision_at'] == december['cutoff'], '202012 old clock')
        if group[0] in 'CDE':
            file, release_sha = DECEMBER_SAMPLE_RELEASES[group[0]]
            _, released = pinned(CTL/file, release_sha)
            desc = json.loads(released)['sample']
            pp, pre = pinned(Path(desc['path']), desc)
            pre = json.loads(pre)
            ids = {str(n).removeprefix('SHARADAR:') for n in pre['native_ids']}
            need(ids == {x.split(':')[1] for x in december['natives']} and
                 set(pre['sources']) == names and pre['period'] == '202012' and
                 pre.get('decision_at', pre.get('signal_at')) == december['cutoff'], '202012 old group sample')
        groups.append(dict(group=group, keys=count*18, ready=p, body=item[payload], prespecification=pp))
    overlay_pin, data = pinned(historical.OVERLAY, historical.PUBLIC_PINS[historical.OVERLAY])
    overlay = json.loads(data)
    need(overlay['base_expected_rows_pin'] == groups[3]['body'] and
         overlay['scope']['period_id'] == '202012' and tuple(overlay['scope']['security_ids']) == december['natives']
         and overlay['field'] == 'parameters' and overlay['expected_patched_keys'] == 126
         and len(overlay['changes_by_source']) == 7, '202012 C106 binding')
    reuse['202012'] = dict(keys=sum(g['keys'] for g in groups), decision_at=december['cutoff'],
                           groups=groups, required_metadata_overlay=overlay_pin)
    return reuse


def public_plan():
    engine = base()
    hist = engine.load(engine.HIST, '_c118_c109')
    _, _, cards, _, _, _, flows = hist.scope()
    sched_pin, data = pinned(engine.SAMPLE, engine.PUBLIC[engine.SAMPLE])
    schedule = json.loads(data)
    reuse = published_reuse(engine, hist, schedule, cards)
    years = {}
    for year in range(2010, 2026):
        periods = [m['period'] for m in schedule['months']
                   if m['period'][:4] == str(year) and m['period'] not in RESERVED]
        scopes = engine.month_specs(schedule, cards, periods)
        months = {p: dict(decision_at=s['cutoff'], native_ids=list(s['natives']),
                          keys=len(s['keys']), source_count=162, native_count=18,
                          expected_key_sha256=engine.key_digest(s['keys']),
                          c110_tab_key_sha256=s['c110_tab_key_sha256']) for p, s in scopes.items()}
        years[str(year)] = dict(periods=periods, keys=sum(m['keys'] for m in months.values()), months=months)
    remaining = [p for y in years.values() for p in y['periods']]
    require_months = {f'{y}{m:02d}' for y in range(2010,2026) for m in range(1,13)}
    need(len(remaining) == len(set(remaining)) == 188
         and set(remaining).isdisjoint(reuse) and set(remaining) | set(reuse) == require_months
         and sum(y['keys'] for y in years.values()) == 548208, 'full phase partition')
    first_payload = sum(reuse[p]['bodies'][0]['bytes'] for p in ('201002','201003'))
    first_ready = reuse['201002']['ready']['bytes']
    plan = dict(status='C118_PUBLIC_REMAINING_HISTORY_PLAN', years=years, remaining_months=188,
                remaining_keys=548208, original_new_months=190, original_new_keys=554040,
                reused=reuse, sample_schedule=sched_pin, caps=engine.CAPS,
                cumulative_initial_charge_bytes=first_payload+first_ready,
                c117_already_generated_payload_bytes=first_payload, c117_ready_bytes=first_ready,
                fixed_carrier_ready=dict(path=str(engine.OWNED_READY),bytes=14566,sha256=engine.OWNED_READY_SHA),
                formula_adapter=dict(path=str(BASE),bytes=11441,sha256=BASE_SHA), effects=False)
    return engine, hist, cards, flows, schedule, plan


def validate_months(plan, periods, completed=()):
    need(isinstance(periods, list) and periods and all(isinstance(p,str) for p in periods)
         and periods == sorted(set(periods)) and len({p[:4] for p in periods}) == 1, 'single-year explicit periods')
    year = plan['years'].get(periods[0][:4], {})
    need(set(periods) <= set(year.get('periods', ())) and not set(periods) & set(completed),
         'period held outside current scope or already completed')
    return year


def existing_runs(runs):
    done = set()
    used = 0
    for folder in runs.iterdir():
        if folder.name == '.lock':
            continue
        need(folder.is_dir() and not folder.is_symlink(), 'unexpected prior run member')
        for member in folder.iterdir():
            need(member.is_file() and not member.is_symlink(), 'unexpected prior run output')
            used += member.stat().st_size
        ready = folder/'READY.json'
        if ready.exists():
            need(ready.stat().st_size < 65536, 'prior readiness metadata size')
            prior = json.loads(ready.read_bytes())
            months = prior['months']
            need(prior['status']=='C116_MONTHLY_INDEPENDENT_EXPECTATIONS_READY' and prior['origin']=='REAL'
                 and prior['effects'] is False and not done.intersection(months), 'prior completion census')
            done.update(months)
    return done, used


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--release', type=Path, required=True)
    parser.add_argument('--release-sha256', required=True)
    args = parser.parse_args()
    auth_pin, raw = pinned(args.release.resolve(), args.release_sha256)
    authority = json.loads(raw)
    ready_pin, ready_raw = pinned(HERE/'CODE_READY.json', authority['code_ready'])
    code_ready = json.loads(ready_raw)
    plan_pin, plan_raw = pinned(HERE/'remaining_plan.json', authority['plan'])
    _, manifest_raw = pinned(HERE/'delivery_manifest.json', code_ready['manifest'])
    pinned(Path(__file__).resolve(), json.loads(manifest_raw)['members']['launch.py'])
    engine, hist, cards, flows, schedule, computed = public_plan()
    need(json.loads(plan_raw) == computed and code_ready['plan'] == plan_pin
         and authority['status']=='ROOT_RELEASED_C118_EXPLICIT_YEAR_SLICE'
         and authority['caps'] == engine.CAPS and authority['carrier_ready'] == computed['fixed_carrier_ready']
         and authority['effects'] is False, 'release scope/bindings')
    periods = authority['periods']
    validate_months(computed, periods)
    scopes = engine.month_specs(schedule, cards, periods)
    need(authority['keys'] == sum(len(s['keys']) for s in scopes.values()), 'released key count')
    output = Path(authority['output_directory'])
    runs = HERE/'runs'
    need(output.resolve() == output and output.parent == runs and not output.exists()
         and output.name != '.lock', 'exclusive output directory')
    runs.mkdir(exist_ok=True)
    with (runs/'.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        done, used = existing_runs(runs)
        validate_months(computed, periods, done)
        reserved = used + computed['cumulative_initial_charge_bytes'] + engine.CAPS['year_output_bytes']
        need(reserved <= engine.CAPS['prospective_history_output_bytes']
             and shutil.disk_usage(runs).free >= engine.CAPS['minimum_free_bytes'] + engine.CAPS['year_output_bytes'],
             'cumulative output / free-space budget')
        need(not output.exists(), 'run directory already used')
        mods = hist.modules()
        carrier = engine.load(engine.CARRIER, '_c118_c114')
        print(f'C118_START pid={os.getpid()} periods={",".join(periods)}', flush=True)
        try:
            with closing(carrier.Carrier(authority['carrier_ready'], 'REAL')) as owned:
                result = engine.calculate(output, owned, scopes, hist, cards, mods, flows, 'REAL',
                        dict(carrier_ready=authority['carrier_ready'], release=auth_pin, plan=plan_pin,
                             code_ready=ready_pin, independent_formulas=mods[-1]))
        except Exception as exc:
            if output.is_dir():
                with (output/'FAILURE.json').open('x', encoding='utf-8') as f:
                    json.dump(dict(error=type(exc).__name__, reason=str(exc), automatic_retry=False),f)
            raise
        print('C118_DONE', sum(m['keys'] for m in result['months'].values()), flush=True)


if __name__ == '__main__':
    main()
