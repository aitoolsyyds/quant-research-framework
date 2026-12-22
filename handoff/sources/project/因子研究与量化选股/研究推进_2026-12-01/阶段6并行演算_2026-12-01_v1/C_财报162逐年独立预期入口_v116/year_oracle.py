"""Bind the existing independent oracle to a batch of explicit monthly sample axes."""
import argparse
from collections import Counter, defaultdict
from contextlib import ExitStack, closing
import gzip
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
from types import ModuleType
import sys

HERE = Path(__file__).resolve().parent
NUM = HERE.parent
SAMPLE = NUM / 'C_财报162全历史预期样本与共享载体规划_v110' / 'monthly_sample_schedule.json'
HIST = NUM / 'C_财报162首201001月独立预期_v109' / 'historical.py'
CARRIER = NUM / 'C_财报共享载体失败回执修复_v114' / 'carrier.py'
OWNED_READY = CARRIER.parent / 'real_558_carrier_v1' / 'CARRIER_READY.json'
PROD_PLAN = NUM / 'D_财报162前两月统一批次准备_v111' / 'production_plan.json'
JAN_READY = HIST.parent / 'EXPECTED_READY.json'
PUBLIC = {
    SAMPLE: '6b5c39989141b7fa1a4292e2bb15b2d0b9088b629d521c10ebd990d0187bee7a',
    HIST: 'c217f0e26958060c8de3b5591d5b16321f0430c754aadeb1b017251bd96b34ae',
    CARRIER: '2ab3b6ea8951a5fd710b183c8332494086ea9ca347f847fd344d0e934eb363b9',
    PROD_PLAN: 'a81af1ff83f6c4dd23122a6801db0fe247a4132d437f9bd7e6f664709343920a',
    JAN_READY: 'bf5d7a0edda9cbc5fafff35e80c62c07b98e9b7867b181b301550bbb4bf0474a',
}
OWNED_READY_SHA = '76fbfc730fb5a76b34a7bb9bb021cabeb563ce48ca34805dfe53f15768b64538'
FIRST_MONTHS = ('201002', '201003')
CAPS = dict(year_output_bytes=64 << 20, prospective_history_output_bytes=640 << 20,
            rss_bytes=2 << 30, minimum_free_bytes=8 << 30, threads=2)


def need(value, message):
    if not value:
        raise ValueError(message)


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def pin(path):
    with path.open('rb') as file:
        return dict(path=str(path), bytes=path.stat().st_size,
                    sha256=hashlib.file_digest(file, 'sha256').hexdigest())


def read(path, digest):
    raw = path.read_bytes()
    need(sha(raw) == digest, f'pin mismatch: {path.name}')
    return raw


def load(path, name):
    module = ModuleType(name)
    module.__file__ = str(path)
    sys.modules[name] = module
    exec(compile(read(path, PUBLIC[path]), str(path), 'exec'), vars(module))
    return module


def key_digest(keys):
    return sha(json.dumps(sorted(keys), separators=(',', ':')).encode())


def month_specs(schedule, cards, periods):
    periods = tuple(periods)
    need(1 <= len(periods) <= 12 and periods == tuple(sorted(set(periods))) and
         all(re.fullmatch(r'\d{4}(0[1-9]|1[0-2])', period) for period in periods)
         and len({period[:4] for period in periods}) == 1, 'one sorted unique calendar-year slice required')
    by_period = {m['period']: m for m in schedule['months']}
    scopes = {}
    for period in periods:
        match = by_period[period]
        natives = tuple(sorted(f'SHARADAR:{native}' for native in match['sample_native_ids']))
        sources = sorted(card['source_id'] for card in cards)
        need(len(natives) == len(set(natives)) == 18 and len(sources) == len(set(sources)) == 162
             and sorted(schedule['source_ids']) == sources, 'month exact sample axis')
        keys = {(sid, source, period, 'raw_exact') for sid in natives for source in sources}
        tab_sha = sha(''.join('\t'.join(k) + '\n' for k in sorted(keys)).encode())
        need(tab_sha == match['key_sha256'] and len(keys) == match['sample_keys'] == 2916,
             'frozen monthly tab-key scope')
        scopes[period] = dict(natives=natives, cutoff=match['score'], keys=keys, c110_tab_key_sha256=tab_sha)
    return scopes


def check_january(scope, meta):
    need(meta['period'] == '201001' and meta['decision_at'] == scope['cutoff']
         and meta['expected_key_sha256'] == key_digest(scope['keys']) and
         (meta['keys'], meta['native_count'], meta['source_count'], meta['effects']) == (2916, 18, 162, False),
         'C109 January public readiness drift')
    return meta['expected_rows']  # Descriptor only. Body comparison is a separately adopted read.


def check_production(scopes, plan):
    for period in set(scopes) & set(plan['months']):
        s, p = scopes[period], plan['months'][period]
        need(tuple(sorted(p['sample_natives'])) == s['natives'] and
             p['decision_at'] == s['cutoff'] and p['sample_key_sha256'] == key_digest(s['keys']),
             'D111 independent control mismatch')


def calculate(output, source, scopes, hist, cards, mods, flow_specs, origin, inputs):
    """Fetch an immutable archive's native records once; rebuild selection per monthly clock."""
    p, t, _, _, mixed, _ = mods
    jkp_ref, osap_ref = t.Reference(source.reference), mixed.O.Reference(source.reference)
    oracle = hist.AtDate(mods, cards, flow_specs)
    by_native = defaultdict(list)
    for period, scope in scopes.items():
        for native in scope['natives']:
            by_native[native].append(period)
    counts = {period: Counter() for period in scopes}
    keys = {period: set() for period in scopes}
    visibility = {period: {} for period in scopes}
    bytes_written = 0
    output.mkdir()
    with ExitStack() as stack:
        raw_files = {period: stack.enter_context((output / f'{period}.partial.ndjson.gz').open('xb'))
                     for period in scopes}
        streams = {period: stack.enter_context(gzip.GzipFile(filename='', fileobj=file, mode='wb',
                   compresslevel=4, mtime=0)) for period, file in raw_files.items()}
        for native, periods in sorted(by_native.items()):
            records = tuple(source.records(native))
            for period in periods:
                cutoff = t.instant(scopes[period]['cutoff'])
                context = oracle.context(native, period, cutoff, records, jkp_ref, osap_ref)
                visibility[period][native] = {k: context[k] for k in
                    ('linked_count', 'visible_count', 'later_version_count')}
                for card in cards:
                    row = oracle.answer(context, card)
                    if origin == 'ARTIFICIAL':
                        row['origin'] = origin
                    key = tuple(row[k] for k in ('security_id', 'source_id', 'period_id', 'component_id'))
                    need(key not in keys[period] and key in scopes[period]['keys'], 'independent answer identity')
                    need(row['signal_available_at'] == cutoff.isoformat() and
                         row['actual_available_at'] is row['actual_published_at'] is None, 'output clock provenance')
                    keys[period].add(key)
                    counts[period][row['state']] += 1
                    streams[period].write((json.dumps(row, ensure_ascii=False, default=str,
                                                        separators=(',', ':')) + '\n').encode())
                oracle.cross_views.clear()
            bytes_written = sum(file.tell() for file in raw_files.values())
            need(bytes_written < CAPS['year_output_bytes'] and p.rss() < CAPS['rss_bytes'],
                 'output/RSS cap during yearly run')
    data = {}
    for period, scope in scopes.items():
        need(keys[period] == scope['keys'], 'complete monthly axes')
        partial = output / f'{period}.partial.ndjson.gz'
        final = output / f'{period}.ndjson.gz'
        partial.rename(final)
        data[period] = dict(keys=len(keys[period]), source_count=len(cards), native_count=len(scope['natives']),
                            decision_at=scope['cutoff'], expected_key_sha256=key_digest(keys[period]),
                            c110_tab_key_sha256=scope['c110_tab_key_sha256'], states=counts[period],
                            expected_rows=pin(final), asof_candidate_counts=visibility[period])
    ready = dict(status='C116_MONTHLY_INDEPENDENT_EXPECTATIONS_READY', origin=origin, months=data,
                 effects=False, output_member_bytes=sum(m['expected_rows']['bytes'] for m in data.values()),
                 distinct_native_record_loads=len(by_native), original_table_opens=0,
                 prepared_709_opens=0, producer_result_opens=0, pid=os.getpid(), peak_rss=p.rss(), inputs=inputs)
    encoded = (json.dumps(ready, ensure_ascii=False, sort_keys=True, indent=2) + '\n').encode()
    need(len(encoded) < 65536 and ready['output_member_bytes'] + len(encoded) <= CAPS['year_output_bytes']
         and p.rss() < CAPS['rss_bytes'], 'ready/resource bounds')
    staging = output / 'READY.pending'
    with staging.open('xb') as file:
        file.write(encoded)
    staging.rename(output / 'READY.json')
    return ready


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--release', type=Path, required=True)
    parser.add_argument('--release-sha256', required=True)
    args = parser.parse_args()
    release_path = args.release.resolve()
    authority = json.loads(read(release_path, args.release_sha256))
    output = Path(authority['output_directory'])
    need(authority['status'] == 'ROOT_RELEASED_C116_INDEPENDENT_EXPECTATIONS_ONLY' and
         authority['caps'] == CAPS and authority['effects'] is False and
         authority['scope'] == 'C115_OWNED_CARRIER_ONLY' and
         output.resolve() == output and output.parent == HERE and not output.exists(), 'release scope')
    launch = pin(HERE / 'CODE_READY.json')
    manifest = pin(HERE / 'delivery_manifest.json')
    need(authority['code_ready'] == launch and authority['entry_manifest'] == manifest and
         authority['entry_manifest'] == json.loads((HERE / 'CODE_READY.json').read_bytes())['manifest'],
         'released entry version')
    listed = json.loads((HERE / 'delivery_manifest.json').read_bytes())['members']
    need(listed['year_oracle.py'] == pin(Path(__file__).resolve()), 'released executable digest')
    ready_pin = authority['carrier_ready']
    need(Path(ready_pin['path']) == OWNED_READY and ready_pin['sha256'] == OWNED_READY_SHA
         and ready_pin['bytes'] == 14566 and authority['periods'] == list(FIRST_MONTHS), 'first adopted carrier/month binding')
    hist = load(HIST, '_c116_historical')
    _, _, cards, _, _, _, flow_specs = hist.scope()
    mods = hist.modules()
    scopes = month_specs(json.loads(read(SAMPLE, PUBLIC[SAMPLE])), cards, authority['periods'])
    check_production(scopes, json.loads(read(PROD_PLAN, PUBLIC[PROD_PLAN])))
    carrier = load(CARRIER, '_c116_carrier')
    need(shutil.disk_usage(HERE).free >= CAPS['minimum_free_bytes'] + CAPS['year_output_bytes'], 'disk reserve')
    print(f'C116_START pid={os.getpid()} periods={",".join(scopes)}', flush=True)
    try:
        with closing(carrier.Carrier(ready_pin, 'REAL')) as owned:
            result = calculate(output, owned, scopes, hist, cards, mods, flow_specs, 'REAL',
                               dict(carrier_ready=ready_pin, release=pin(release_path), entry=launch,
                                    source_schedule=pin(SAMPLE), independent_formulas=mods[-1]))
    except Exception as exc:
        if output.is_dir():
            with (output / 'FAILURE.json').open('x', encoding='utf-8') as file:
                json.dump(dict(pid=os.getpid(), error=type(exc).__name__, message=str(exc),
                               automatic_reread=False, effects=False), file, ensure_ascii=False)
        raise
    print(f'C116_DONE pid={os.getpid()} keys={sum(m["keys"] for m in result["months"].values())}', flush=True)


if __name__ == '__main__':
    main()
