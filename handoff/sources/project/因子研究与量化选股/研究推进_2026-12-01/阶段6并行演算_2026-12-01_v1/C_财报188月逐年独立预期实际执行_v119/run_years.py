"""Run the exact released jobs serially and record all per-year readback evidence."""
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
import subprocess
import sys
from functools import lru_cache

HERE = Path(__file__).resolve().parent
NUM = HERE.parent
ENTRY = NUM / 'C_财报162逐年独立预期通用适配_v118'
CTL = NUM.parents[1] / '中控/新中控接手_2026-12-01'
INDEX = CTL / 'C119财报剩余188月逐年独立预期放行索引_v1.json'
INDEX_SHA = '7d305e379960caf2173f8cdb7bc2ad38596b853e5851c59ef1b5f53c1695d870'
PLAN_SHA = 'd1f39bd61b23438975c609b0a56d692eae83e7467d66e09fe9b0aee03d9b50c7'
C109 = CTL / 'C109财报162首201001月2916键独立预期准备放行_v1.json'
C109_SHA = '19c2a72ee41b54bb608ce234e65bf89eb9e3f022405ca935141b5f923e2bbfda'
KEY = ('security_id', 'source_id', 'period_id', 'component_id')
CLOCKS = ('native_assumed_available_at', 'model_anchor_next_session_close')
FORMULA_PINS = {
    'prepare.py': '76180ebb78ac482717306b18a6244d1f97960de08c9e1152cfee25ea68e71dc6',
    'oracle.py': '5e81ca5a26f142028968c198732a599466c10685a63324c11fcde03c94fc300f',
    'flow_oracle.py': '35f609424ae927dafea292dbb8db4d82df3de4956d5c5380c005728bcac17414',
    'statistics_oracle.py': '1947ee80c162c3dee7109ec77b914e106e039414e8ffc451737d4d18deebe227',
    'repair.py': 'c89144ee1d45e18b139bc3d324c599880aa99d07988bced4c95e680071338143',
    'c104_metadata_overlay.json': '47d68353a5283a678736c8760fcbf34bcbcfefcb81f713d4d45175f5ee6867ce',
}
CONTROL_READS = []


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def digest(data):
    return hashlib.sha256(data).hexdigest()


def open_pin(path, expected=None, control=True):
    require(path.is_absolute() and path.resolve() == path, 'canonical path')
    data = path.read_bytes()
    pin = dict(path=str(path), bytes=len(data), sha256=digest(data))
    require(expected is None or expected in (pin, pin['sha256']), f'pin:{path.name}')
    if control:
        CONTROL_READS.append(pin)
    return pin, data


def obj(desc):
    return json.loads(open_pin(Path(desc['path']), desc)[1])


def write(name, body):
    with (HERE/name).open('x', encoding='utf-8') as handle:
        json.dump(body,handle,ensure_ascii=False,sort_keys=True,indent=2)
        handle.write('\n')


@lru_cache(maxsize=32768)
def moment(value):
    result = datetime.fromisoformat(value)
    require(result.utcoffset() is not None, 'naive timestamp')
    return result


def leaves(items, cutoff):
    require(isinstance(items, list), 'ordered dependencies')
    result = []
    for item in items:
        require(item.get('actual_available_at') is item.get('actual_published_at') is None, 'actual publication claim')
        for name in CLOCKS:
            if item.get(name):
                c = moment(item[name])
                require(c <= cutoff, 'future dependency')
                result.append(c)
    return result


def verify_month(period, item, month, source_cards, output):
    sample = set(month['native_ids'])
    cutoff = moment(month['decision_at'])
    payload = item['expected_rows']
    path = output / f'{period}.ndjson.gz'
    require(Path(payload['path']) == path and item['decision_at'] == month['decision_at']
            and item['keys'] == month['keys'] == 2916 and item['source_count'] == 162 and
            item['native_count'] == len(sample) == 18, 'monthly scope')
    require(set(item['asof_candidate_counts']) == sample, 'visibility native axis')
    for cell in item['asof_candidate_counts'].values():
        require(all(type(cell[k]) is int and cell[k] >= 0 for k in
                ('linked_count','visible_count','later_version_count')) and
                cell['visible_count'] + cell['later_version_count'] <= cell['linked_count'], 'as-of visibility')
    keys, counts = set(), Counter()
    refs, branch_refs = 0, 0
    with gzip.GzipFile(fileobj=io.BytesIO(open_pin(path,payload,control=False)[1])) as stream:
        for line in stream:
            row = json.loads(line)
            key = tuple(row[k] for k in KEY)
            native, src = key[:2]
            require(native in sample and src in source_cards and key[2:] == (period,'raw_exact')
                    and key not in keys, ('month/keys',key))
            keys.add(key)
            spec = source_cards[src]
            require(row['origin'] == 'REAL' and row['source_version'] == spec['source_version'] and
                    row['project_version'] == spec['project_version'] and row['parameters'] == spec['parameters'] and
                    row['unit_basis'] == spec['output_unit'], ('source metadata',key))
            require(row['signal_available_at'] == month['decision_at'] and
                    row['actual_available_at'] is row['actual_published_at'] is None, ('signal clock',key))
            latest = row['latest_input_available_at']
            require(latest is None or moment(latest) <= cutoff, ('row clock',key))
            state, value = row['state'], row['raw_exact']
            require(state in ('FINITE','SOURCE_NULL','HELD') and
                    (isinstance(value,str) if state=='FINITE' else value is None), ('numeric state',key))
            approx = src.rsplit(':',1)[-1] in ('ocfq_saleq_std','saleq_su')
            kind = ('decimal100_reference','abs1e-12_plus_rel1e-12') if approx else ('rational_exact','exact_fraction')
            require((row['raw_kind'],row['comparison'])==kind and row['producer_wire_kind']=='rational_exact',
                    ('comparison wire',key))
            if state == 'FINITE':
                parsed = Decimal(value) if approx else Fraction(value)
                require(not approx or parsed.is_finite(), ('nonfinite decimal',key))
            top = leaves(row['used'], cutoff)
            refs += len(row['used'])
            if top and latest is not None:
                require(max(top) <= moment(latest), ('required clock',key))
            for branch in row.get('branch_details', {}).values():
                leaves(branch['used'], cutoff)
                branch_refs += len(branch['used'])
            counts[state] += 1
    wire = digest(json.dumps(sorted(keys),separators=(',',':')).encode())
    tab = digest(''.join('\t'.join(k)+'\n' for k in sorted(keys)).encode())
    require(keys == {(n,s,period,'raw_exact') for n in sample for s in source_cards}
            and wire == item['expected_key_sha256'] == month['expected_key_sha256']
            and tab == item['c110_tab_key_sha256'] == month['c110_tab_key_sha256']
            and counts == item['states'], 'complete month digest/census')
    return dict(keys=len(keys),states=counts,leaf_refs=refs,branch_refs=branch_refs,output=payload,
                decision_at=month['decision_at'],expected_key_sha256=wire)


def preflight():
    index_pin, raw = open_pin(INDEX,INDEX_SHA)
    index = json.loads(raw)
    code = index['code_manifest']
    require(Path(code['path']) == ENTRY/'delivery_manifest.json', 'entry manifest path')
    entry_pin = obj(code)['members']['launch.py']
    require(Path(entry_pin['path']) == ENTRY/'launch.py', 'entry path')
    open_pin(ENTRY/'launch.py', entry_pin)
    plan_pin, raw = open_pin(ENTRY/'remaining_plan.json',PLAN_SHA)
    plan = json.loads(raw)
    oracle_control = json.loads(open_pin(C109,C109_SHA)[1])
    source_cards = obj(oracle_control['canonical_wire_mapping'])['sources']
    require(len(source_cards)==162 and index['max_parallel']==1 and index['stop_on_failure'] is True
            and index['retry_authorized'] is False and index['effects'] is False and index['prepared_709_reopens']==0
            and set(index['old_reserved_months']) == set(plan['reused']), 'root scope')
    releases = []
    for year, entry in zip(map(str,range(2010,2026)),index['releases'],strict=True):
        release = obj(entry['release'])
        year_plan = plan['years'][year]
        directory = Path(release['output_directory'])
        require(entry['year']==year and release['periods']==year_plan['periods']
                and entry['months']==len(year_plan['periods']) and entry['keys']==release['keys']==year_plan['keys']
                and release['plan']==plan_pin and release['carrier_ready']==plan['fixed_carrier_ready']
                and release['caps']==plan['caps'] and release['effects'] is False
                and directory.parent==ENTRY/'runs' and not directory.exists(), ('release scope',year))
        releases.append((year,entry['release'],release))
    require(len({r['output_directory'] for _,_,r in releases})==16 and
            sum(len(r['periods']) for _,_,r in releases)==index['remaining_months']==188 and
            sum(r['keys'] for _,_,r in releases)==index['remaining_keys']==548208 and
            (index['year_output_cap'],index['cumulative_output_cap'])==
            (plan['caps']['year_output_bytes'],plan['caps']['prospective_history_output_bytes']), 'global scope')
    return index_pin, entry_pin, plan, source_cards, releases


def verify_year(ready_pin, release_pin, authority, year, plan, cards, child):
    ready = obj(ready_pin)
    inputs = ready['inputs']
    require(ready['status']=='C116_MONTHLY_INDEPENDENT_EXPECTATIONS_READY' and ready['origin']=='REAL'
            and ready['pid']==child and ready['effects'] is False and
            all(ready[k]==0 for k in ('original_table_opens','prepared_709_opens','producer_result_opens'))
            and inputs['release']==release_pin and inputs['plan']==authority['plan']
            and inputs['code_ready']==authority['code_ready'] and inputs['carrier_ready']==authority['carrier_ready']
            and {Path(d['path']).name:d['sha256'] for d in inputs['independent_formulas']}==FORMULA_PINS,
            'READY scope/inputs')
    require(set(ready['months'])==set(authority['periods']) and
            ready['peak_rss'] <= authority['caps']['rss_bytes'], 'READY months and RSS')
    output = Path(authority['output_directory'])
    months = {}
    for period in authority['periods']:
        months[period] = verify_month(period,ready['months'][period],plan['years'][year]['months'][period],cards,output)
        print(f'C119_MONTH_VERIFIED {period} keys={months[period]["keys"]}',flush=True)
    out_bytes=sum(m['output']['bytes'] for m in months.values())
    require(out_bytes==ready['output_member_bytes'] and out_bytes+ready_pin['bytes']<=authority['caps']['year_output_bytes']
            and {p.name for p in output.iterdir()}=={'READY.json',*(f'{p}.ndjson.gz' for p in months)}
            and sum(m['keys'] for m in months.values())==authority['keys'], 'year budget/census')
    return dict(year=year, result_ready=ready_pin, months=months, ready_and_output_bytes=out_bytes+ready_pin['bytes'],
                actual_child_pid=child, actual_child_exit=0, child_peak_rss=ready['peak_rss'],
                distinct_native_record_loads=ready['distinct_native_record_loads'],
                owned_output_files_read_once=len(months), original_prepared_opens=0, effects=False)


def main():
    index, entry, plan, cards, releases = preflight()
    write('preflight.json',dict(index=index,entry=entry,years=[y for y,_,_ in releases],metadata_reads=list(CONTROL_READS),
                                supervisor_pid=os.getpid(),prepared_709_opens=0,effects=False))
    cumulative = plan['cumulative_initial_charge_bytes']
    for year, release_pin, authority in releases:
        log_path = HERE/f'{year}.native.log'
        cmd = [sys.executable,'-B','-u',entry['path'],'--release',release_pin['path'],'--release-sha256',release_pin['sha256']]
        with log_path.open('xb') as log:
            child = subprocess.Popen(cmd,stdout=log,stderr=subprocess.STDOUT)
            print(f'C119_YEAR_START {year} pid={child.pid}',flush=True)
            write(f'{year}.started.json',dict(year=year,pid=child.pid,command=cmd,release=release_pin))
            code = child.wait()
        write(f'{year}.exit.json',dict(year=year,pid=child.pid,exit=code))
        print(f'C119_YEAR_EXIT {year} pid={child.pid} exit={code}',flush=True)
        require(code==0, f'{year} native exit {code}, serial run stopped')
        ready = Path(authority['output_directory'])/'READY.json'
        data = ready.read_bytes()
        ready_pin = dict(path=str(ready),bytes=len(data),sha256=digest(data))
        report = verify_year(ready_pin,release_pin,authority,year,plan,cards,child.pid)
        cumulative += report['ready_and_output_bytes']
        require(cumulative <= plan['caps']['prospective_history_output_bytes'], 'cumulative output')
        report['cumulative_output_bytes_including_c117'] = cumulative
        write(f'{year}.verified.json',report)
        print(f'C119_YEAR_VERIFIED {year} months={len(report["months"])} bytes_cumulative={cumulative}',flush=True)
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * (1 if sys.platform=='darwin' else 1024)
    write('ALL_VERIFIED.json',dict(status='C119_ALL_RELEASED_YEARS_VERIFIED',years=16,months=188,keys=548208,
                                cumulative_output_bytes_including_c117=cumulative, supervisor_pid=os.getpid(),
                                verifier_peak_rss_bytes=rss,control_read_ledger=CONTROL_READS,effects=False,
                                original_prepared_opens=0,production_answers_opened=0))
    print(f'C119_COMPLETE pid={os.getpid()} months=188 keys=548208',flush=True)


if __name__ == '__main__':
    try:
        main()
    except Exception as exc:
        write('FAILURE.json',dict(error=type(exc).__name__,reason=str(exc),pid=os.getpid(),automatic_retry=False))
        raise
