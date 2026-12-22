"""Measure one pilot snapshot using control records and native symbols only."""
from collections import Counter, defaultdict
from datetime import datetime, timezone
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import shutil
import statistics
import subprocess
import time
from zoneinfo import ZoneInfo

HERE = Path(__file__).resolve().parent
PIPELINE = HERE.parent
SCOPE = 'fiscal162.201104.201105'
RUN = PIPELINE/'adapters/runs'/SCOPE
STATE = PIPELINE/'runtime/state'
MAX = 3 << 20
LOCAL = ZoneInfo('Australia/Melbourne')


def control(path, cap=MAX):
    assert path.is_file() and path.resolve()==path
    with path.open('rb') as f:
        stat = os.fstat(f.fileno())
        assert stat.st_size <= cap, path
        raw = f.read(stat.st_size)
    return raw, dict(path=str(path), bytes=len(raw), sha256=sha256(raw).hexdigest(), mtime_ns=stat.st_mtime_ns)


def doc(path):
    raw, pin = control(path)
    return json.loads(raw), pin


def date_local(ns):
    return datetime.fromtimestamp(ns/1_000_000_000, LOCAL).isoformat()


def sample_counts(path):
    raw, pin = control(path)
    lines = raw.decode().split('Call graph:\n')[1].split('\nTotal number in stack')[0].splitlines()
    threads = []
    for line in lines:
        if thread := re.match(r'^    (\d+) (Thread_.*)$', line):
            threads.append((int(thread[1]), thread[2], []))
        elif row := re.match(r'^([ +!:|]+)(\d+) (.+)$',line):
            threads[-1][2].append((len(row[1]),int(row[2]),row[3].split(' + ')[0]))
    def summarize(total, name, rows):
        categorized, included = Counter(), Counter()
        # Attribute residual visits to each path, without double-counting descendants.
        stack, nodes = [], []
        for indent, count, symbol in rows:
            while stack and stack[-1][0]>=indent:
                stack.pop()
            names = tuple(n[2] for n in stack)+(symbol,)
            if stack:
                stack[-1][3]+=count
            node = [indent,count,symbol,0,names]
            stack.append(node)
            nodes.append(node)
        assert sum(n[1]-n[3] for n in nodes)==total
        for _,count,_,children,names in nodes:
            visits=count-children
            assert visits>=0
            if not visits:
                continue
            tags={
                'python_gc': any('_Py_RunGC ' in s or 'gc_collect_main ' in s for s in names),
                'json_native': any(' (in _json.' in s or ' (in _ujson.' in s for s in names),
                'directory_and_stat': any(re.search(r'(ScandirIterator|readdir|stat64|fstatat|lstat|posix_stat)',s) for s in names),
                'crypto_hash_native': any(re.search(r'sha256|HASHlib',s,re.I) for s in names),
                'parquet_arrow_native': any(re.search(r'\(in (_parquet|libparquet|libarrow)',s) for s in names),
                'explicit_numeric_symbol': any(re.search(r'_PyLong_GCD|math_gcd|mpd_q|libmpdec',s) for s in names),
                'native_coarse_sum_symbol': any(s.startswith('builtin_sum ') for s in names),
                'blocking_wait_symbol': any(re.search(r'kevent|semaphore_wait|pthread_cond_wait',s) for s in names),
                'disk_syscall_symbol': any(re.match(r'\w*(pread|pwrite|fsync)\w* ',s) for s in names),
            }
            for tag, present in tags.items():
                if present:
                    included[tag]+=visits
            label = next((tag for tag in ('python_gc','json_native','directory_and_stat',
                         'crypto_hash_native','explicit_numeric_symbol','blocking_wait_symbol',
                         'parquet_arrow_native','disk_syscall_symbol') if tags[tag]), 'other_or_unresolved')
            categorized[label]+=visits
        assert sum(categorized.values())==total
        return dict(thread=name, ticks=total, nonoverlapping=dict(categorized), inclusive_symbols=dict(included))
    return dict(report=pin, window_seconds=3, interval_milliseconds=10,
                threads=[summarize(*thread) for thread in threads])


def snapshot():
    started=time.time_ns()
    attempt, attempt_ref=doc(RUN/'attempt.json')
    assert attempt['pid']==25858
    root_result, root_result_ref=doc(PIPELINE/'controller_checks/runtime_pilot_start.json')
    raw, events_ref=control(RUN/'ledger.jsonl')
    complete=raw[:raw.rindex(b'\n')+1]
    events=[json.loads(line) for line in complete.splitlines()]
    types=Counter(row['event'] for row in events)
    paths=[r for r in events if r['event']=='PREPARED_RETURNED']
    assert len({r['path'] for r in paths})==len(paths)==709
    assert sum(r['bytes'] for r in paths)==350_760_923
    provider,=(r for r in events if r['event']=='SHARED_PROVIDER_COMMITTED_IN_MEMORY')
    assert (provider['reads'],provider['bytes'])==(709,350_760_923)
    consumed=[]
    observed=[]
    for e in events:
        if e['event'] != 'BUCKET_COMMITTED':
            continue
        period, bucket = e['period'], e['bucket']
        assert period in ('201104','201105') and type(bucket) is int and 0<=bucket<64
        parent=RUN/f'period={period}'/f'bucket={bucket:02d}'
        commit,pin=doc(parent/'commit.json')
        assert commit['status']=='COLUMNAR_BUCKET_ROUNDTRIP_VERIFIED' and commit['origin']=='REAL'
        assert (commit['period'],commit['bucket'],commit['keys'],commit['files'])==(period,bucket,e['keys'],e['paths'])
        assert sum(commit['states'].values())==commit['keys'] and not commit['states'].get('REJECTED',0)
        files=commit['files'].values()
        for f in files:
            item = Path(f['path'])
            assert item.parent==parent and item.suffix=='.parquet' and not item.is_symlink()
            assert item.stat().st_size==f['bytes']
        consumed.append(pin)
        observed.append(dict(period=period,bucket=bucket,keys=commit['keys'],states=commit['states'],
                             table_bytes=sum(f['bytes'] for f in files),commit_mtime_ns=pin['mtime_ns'],
                             commit_local_time=date_local(pin['mtime_ns'])))
    assert len({(r['period'],r['bucket']) for r in observed})==len(observed)
    assert sorted(r['commit_mtime_ns'] for r in observed)==[r['commit_mtime_ns'] for r in observed]
    periods=defaultdict(list)
    for row in observed:
        periods[row['period']].append(row)
    by_period={}
    for period, rows in periods.items():
        first,last=rows[0],rows[-1]
        times=[(b['commit_mtime_ns']-a['commit_mtime_ns'])/1e9
               for a,b in zip(rows,rows[1:])]
        seconds=sum(times)
        by_period[period]=dict(buckets=len(rows),keys=sum(r['keys'] for r in rows),
                              table_bytes=sum(r['table_bytes'] for r in rows),
                              first_commit_at=first['commit_local_time'],last_commit_at=last['commit_local_time'],
                              commit_span_seconds=seconds,median_intercommit_seconds=statistics.median(times) if times else None,
                              min_intercommit_seconds=min(times) if times else None,
                              max_intercommit_seconds=max(times) if times else None,
                              completed_after_first_keys_per_second=sum(r['keys'] for r in rows[1:])/seconds if seconds else None)
    status, status_ref=doc(STATE/'status.json')
    config, config_ref=doc(PIPELINE/'runtime/bundle_v1/pilot_config.json')
    queue,queue_ref=doc(PIPELINE/'runtime/bundle_v1/queue_config.json')
    sample=sample_counts(HERE/'adapter_symbols.sample.txt')
    sample_run,sample_ref=doc(HERE/'sample_execution.json')
    assert sample_run['native_exit']==0 and sample_run['before']['adapter_start_identity']==sample_run['after']['adapter_start_identity']
    stats=shutil.disk_usage(RUN)
    ps=subprocess.run(['/bin/ps','-p','25858','-o','pid=,ppid=,pgid=,lstart=,etime=,time=,%cpu=,rss=,state='],capture_output=True,text=True)
    result=dict(scope=SCOPE,clock='Australia/Melbourne',as_of=date_local(started),started_attempt_at=date_local(attempt_ref['mtime_ns']),
                expected_keys=root_result['keys'],expected_buckets=128,legacy_queue_tasks=len(queue['tasks']),
                provider_reported=provider,ending_ledger_counts=dict(types),complete_ledger_lines=len(events),
                trailing_partial_control_bytes=len(raw)-len(complete),total_committed_keys=sum(r['keys'] for r in observed),
                committed_table_bytes=sum(r['table_bytes'] for r in observed),computed_status_at_check=status['counts'],
                per_period=by_period,ordered_commits=observed,
                attempt_to_first_commit_seconds=(observed[0]['commit_mtime_ns']-attempt_ref['mtime_ns'])/1e9,
                attempt_to_last_commit_seconds=(observed[-1]['commit_mtime_ns']-attempt_ref['mtime_ns'])/1e9,
                scheduler_resources=status['resources'],active_resource_limits=config['resource_limits'],
                run_volume_available_bytes=stats.free,
                above_reserved_disk_bytes=stats.free-config['resource_limits']['min_free_disk_bytes'],
                snapshots_production_ps=dict(exit=ps.returncode,stdout=ps.stdout.strip()),
                stack_sample=sample,
                control_pins=[attempt_ref,root_result_ref,events_ref,status_ref,config_ref,queue_ref,sample_ref,*consumed],
                prepared_bodies_opened_by_observer=0,result_parquet_bodies_opened_by_observer=0,
                production_modified=False,effects=False)
    with (HERE/'observation.json').open('x') as file:
        json.dump(result,file,ensure_ascii=False,indent=2,sort_keys=True)
        file.write('\n')
    print(json.dumps({k:result[k] for k in ('as_of','per_period','expected_keys','total_committed_keys',
                     'committed_table_bytes','attempt_to_first_commit_seconds','attempt_to_last_commit_seconds',
                     'computed_status_at_check','run_volume_available_bytes','above_reserved_disk_bytes',
                     'snapshots_production_ps')},ensure_ascii=False))
    print(json.dumps(sample['threads'],ensure_ascii=False))


if __name__ == '__main__':
    snapshot()
