"""Check C117 outputs against frozen axes and metadata without reading formula inputs."""
from collections import Counter
from datetime import datetime
from decimal import Decimal
from fractions import Fraction
import gzip
import hashlib
import io
import json
import os
from pathlib import Path
import resource
import sys

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
C116 = ROOT / 'C_财报162逐年独立预期入口_v116'
OUT = C116 / 'real_first_two_months_v1'
CTL = ROOT.parents[1] / '中控/新中控接手_2026-12-01'
C109_AUTH = CTL / 'C109财报162首201001月2916键独立预期准备放行_v1.json'
C117_AUTH = CTL / 'C117财报201002与201003独立预期实际计算放行_v1.json'
CARRIER_READY = ROOT / 'C_财报共享载体失败回执修复_v114/real_558_carrier_v1/CARRIER_READY.json'
SCHEDULE = ROOT / 'C_财报162全历史预期样本与共享载体规划_v110/monthly_sample_schedule.json'
D111_PLAN = ROOT / 'D_财报162前两月统一批次准备_v111/production_plan.json'
FIELDS = ('security_id', 'source_id', 'period_id', 'component_id')
CLOCKS = ('native_assumed_available_at', 'model_anchor_next_session_close')
PERIODS = ('201002', '201003')
FORMULA_PINS = {
    'prepare.py': '76180ebb78ac482717306b18a6244d1f97960de08c9e1152cfee25ea68e71dc6',
    'oracle.py': '5e81ca5a26f142028968c198732a599466c10685a63324c11fcde03c94fc300f',
    'flow_oracle.py': '35f609424ae927dafea292dbb8db4d82df3de4956d5c5380c005728bcac17414',
    'statistics_oracle.py': '1947ee80c162c3dee7109ec77b914e106e039414e8ffc451737d4d18deebe227',
    'repair.py': 'c89144ee1d45e18b139bc3d324c599880aa99d07988bced4c95e680071338143',
    'c104_metadata_overlay.json': '47d68353a5283a678736c8760fcbf34bcbcfefcb81f713d4d45175f5ee6867ce',
}
OPENED = {}


def require(condition, where):
    if not condition:
        raise ValueError(where)


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def read(path, expected=None):
    require(path.resolve() == path and path not in OPENED, ('read path/repeat', path.name))
    buf = path.read_bytes()
    desc = dict(path=str(path), bytes=len(buf), sha256=sha(buf))
    require(expected is None or expected in (desc, desc['sha256']), ('pin', path.name))
    OPENED[path] = desc
    return buf


def clock(value):
    result = datetime.fromisoformat(value)
    require(result.utcoffset() is not None, 'naive clock')
    return result


def check_leaves(leaves, cutoff):
    require(isinstance(leaves, list), 'ordered leaf list')
    clocks = []
    for leaf in leaves:
        require(isinstance(leaf, dict), 'leaf wire')
        for name in CLOCKS:
            if leaf.get(name):
                leaf_clock = clock(leaf[name])
                require(leaf_clock <= cutoff, ('future leaf clock', name))
                clocks.append(leaf_clock)
        for name in ('actual_published_at', 'actual_available_at'):
            require(leaf.get(name) is None, 'fabricated actual publication')
    return clocks


def check_month(period, ready, month_sample, plan, sources, kinds):
    desc = ready['expected_rows']
    path = OUT / f'{period}.ndjson.gz'
    date = month_sample['score']
    cutoff = clock(date)
    ids = {f'SHARADAR:{n}' for n in month_sample['sample_native_ids']}
    require(set(plan['sample_natives']) == ids and ready['decision_at'] == plan['decision_at'] == date and
            (ready['keys'], ready['native_count'], ready['source_count']) == (2916, 18, 162), 'month scope')
    require(set(ready['asof_candidate_counts']) == ids, 'candidate visibility scope')
    for cells in ready['asof_candidate_counts'].values():
        require(all(type(cells[k]) is int and cells[k] >= 0
                    for k in ('linked_count', 'visible_count', 'later_version_count'))
                and cells['visible_count'] + cells['later_version_count'] <= cells['linked_count'],
                'as-of counts')
    keys = set()
    counters = Counter()
    for line in gzip.GzipFile(fileobj=io.BytesIO(read(path, desc))):
        row = json.loads(line)
        key = tuple(row[k] for k in FIELDS)
        native, source = key[:2]
        require(key not in keys and native in ids and source in sources and key[2:] == (period, 'raw_exact'),
                ('key', key))
        keys.add(key)
        card = sources[source]
        require(row['origin'] == 'REAL' and
                all(row[k] == card[k] for k in ('source_version', 'project_version')) and
                row['parameters'] == card['parameters'] and row['unit_basis'] == card['output_unit'],
                ('source metadata', key))
        require(row['signal_available_at'] == date and row['actual_available_at'] is row['actual_published_at'] is None,
                ('signal versus actual clocks', key))
        latest = row['latest_input_available_at']
        require(latest is None or clock(latest) <= cutoff, ('output dependency cutoff', key))
        state = row['state']
        raw = row['raw_exact']
        approx = source in kinds
        require(row['producer_wire_kind'] == 'rational_exact' and
                (row['raw_kind'], row['comparison']) ==
                (('decimal100_reference', 'abs1e-12_plus_rel1e-12') if approx else
                 ('rational_exact', 'exact_fraction')), ('raw kind', key))
        require(state in ('FINITE', 'SOURCE_NULL', 'HELD'), ('state', key))
        if state == 'FINITE':
            require(isinstance(raw, str), ('numeric text', key))
            if approx:
                require(Decimal(raw).is_finite(), ('decimal', key))
            else:
                Fraction(raw)
            counters['finite_decimal_reference' if approx else 'finite_exact_rational'] += 1
        else:
            require(raw is None, ('nonfinite raw', key))
        counters[state] += 1
        top = check_leaves(row['used'], cutoff)
        counters['used_refs'] += len(row['used'])
        for branch in row.get('branch_details', {}).values():
            check_leaves(branch['used'], cutoff)
            counters['branch_refs'] += len(branch['used'])
        if top and latest is not None:
            require(max(top) <= clock(latest), ('latest omits required model clock', key))
    digest = sha(json.dumps(sorted(keys), separators=(',', ':')).encode())
    tab_digest = sha(''.join('\t'.join(k) + '\n' for k in sorted(keys)).encode())
    require(keys == {(n, s, period, 'raw_exact') for n in ids for s in sources} and
            digest == ready['expected_key_sha256'] == plan['sample_key_sha256'] and
            tab_digest == ready['c110_tab_key_sha256'] == month_sample['key_sha256'], 'exact axis/hash')
    require({k: counters[k] for k in ready['states']} == ready['states'] and
            sum(ready['states'].values()) == len(keys), 'ready state census')
    return dict(keys=len(keys), decision_at=date, states=ready['states'], checks=dict(counters),
                expected_key_sha256=digest, expected_rows=desc)


def main():
    path = OUT / 'READY.json'
    ready = json.loads(read(path))
    run = json.loads(read(C117_AUTH, '5d84cf637c11a60a81de542f2eda2981ab552d8a6be33fa37775f4b4b8945a51'))
    original = json.loads(read(C109_AUTH, '19c2a72ee41b54bb608ce234e65bf89eb9e3f022405ca935141b5f923e2bbfda'))
    spec = original['canonical_wire_mapping']
    sources = json.loads(read(Path(spec['path']), spec))['sources']
    require(len(sources) == 162, 'registered scope')
    models = ready['inputs']['independent_formulas']
    require({Path(d['path']).name: d['sha256'] for d in models} == FORMULA_PINS, 'all expected formulas')
    for desc in models:
        read(Path(desc['path']), desc)
    inputs = ready['inputs']
    require(inputs['release'] == OPENED[C117_AUTH] and inputs['entry'] == run['code_ready'] and
            inputs['carrier_ready'] == run['carrier_ready'] and Path(inputs['carrier_ready']['path']) == CARRIER_READY,
            'run input pins')
    read(CARRIER_READY, inputs['carrier_ready'])
    read(C116 / 'CODE_READY.json', inputs['entry'])
    schedule = {m['period']:m for m in json.loads(read(SCHEDULE, inputs['source_schedule']))['months']}
    production = json.loads(read(D111_PLAN, 'a81af1ff83f6c4dd23122a6801db0fe247a4132d437f9bd7e6f664709343920a'))
    require((ready['status'], ready['origin'], ready['pid'], ready['effects']) ==
            ('C116_MONTHLY_INDEPENDENT_EXPECTATIONS_READY', 'REAL', 69952, False) and
            set(ready['months']) == set(PERIODS) and
            all(ready[k] == 0 for k in ('original_table_opens', 'prepared_709_opens', 'producer_result_opens')),
            'actual run scope')
    require((HERE / 'native.exit').read_text().strip() == '0' and 'C116_DONE pid=69952 keys=5832'
            in (HERE / 'native.log').read_text(), 'native terminal evidence')
    kinds = {s for s in sources if s.rsplit(':', 1)[-1] in ('ocfq_saleq_std', 'saleq_su')}
    require(len(kinds) == 2, 'independent statistical references')
    months = {p: check_month(p, ready['months'][p], schedule[p], production['months'][p], sources, kinds)
              for p in PERIODS}
    native_union = {sid for p in PERIODS for sid in ready['months'][p]['asof_candidate_counts']}
    require(ready['distinct_native_record_loads'] == len(native_union), 'shared native loads')
    output = list(OUT.iterdir())
    require({p.name for p in output} == {'READY.json', *(f'{p}.ndjson.gz' for p in PERIODS)}
            and sum(p.stat().st_size for p in output) <= run['caps']['year_output_bytes']
            and sum(m['expected_rows']['bytes'] for m in months.values()) == ready['output_member_bytes']
            and ready['peak_rss'] <= run['caps']['rss_bytes'], 'output/resources')
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * (1 if sys.platform == 'darwin' else 1024)
    require(rss <= run['caps']['rss_bytes'], 'QA RSS')
    report = dict(status='C117_EXPECTATION_OUTPUT_READBACK_PASS', months=months, ready=OPENED[path],
                  producer_pid=69952, producer_peak_rss_bytes=ready['peak_rss'], verifier_pid=os.getpid(),
                  verifier_peak_rss_bytes=rss, distinct_native_record_loads=len(native_union),
                  read_ledger=list(OPENED.values()), original_prepared_opens=0, producer_output_comparison_opens=0,
                  carrier_sqlite_opens_in_verifier=0, effects=False)
    with (HERE / 'readback_result.json').open('x', encoding='utf-8') as file:
        json.dump(report, file, ensure_ascii=False, sort_keys=True, indent=2)
        file.write('\n')
    print(f'C117_READBACK_DONE pid={os.getpid()} keys={sum(m["keys"] for m in months.values())}', flush=True)


if __name__ == '__main__':
    main()
