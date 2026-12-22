"""Run isolated AB/BA paired trials. The default CLI only runs artificial inputs."""
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass
import gc
from hashlib import sha256
import json
import os
from pathlib import Path
import resource
import shutil
import statistics
import subprocess
import sys
import time

from gc_scope import shared_heap, settings

HERE=Path(__file__).resolve().parent
MIB=1<<20
ORDERS=('AB','BA','AB','BA','AB')


@dataclass(frozen=True)
class Workload:
    prepare: object
    produce: object
    verify: object
    scope: tuple
    origin: str


def need(ok, why):
    if not ok:
        raise ValueError(why)


def write(path, obj):
    with path.open('x') as f:
        json.dump(obj,f,ensure_ascii=False,allow_nan=False,sort_keys=True,indent=2)
        f.write('\n')


def digest(path):
    s=sha256()
    with path.open('rb') as f:
        for buf in iter(lambda:f.read(1<<20),b''):
            s.update(buf)
    return s.hexdigest()


def rss():
    peak=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    if sys.platform.startswith('linux'):
        current=int(Path('/proc/self/statm').read_text().split()[1])*os.sysconf('SC_PAGE_SIZE')
        return current,peak*1024
    need(sys.platform=='darwin','SUPPORTED_RSS_PLATFORM')
    current=int(subprocess.check_output(['/bin/ps','-p',str(os.getpid()),'-o','rss='],text=True))*1024
    return current,peak


class Meter:
    def __init__(self):
        self.completed=[]
        self.started={}

    def record_gc(self, phase, info):
        generation=info['generation']
        if phase=='start':
            self.started[generation]=time.perf_counter_ns(),time.process_time_ns()
        elif generation in self.started:
            w,c=self.started.pop(generation)
            self.completed.append((generation,time.perf_counter_ns()-w,time.process_time_ns()-c,
                                   info['collected'],info['uncollectable']))

    @contextmanager
    def tracing(self):
        gc.callbacks.append(self.record_gc)
        try:
            yield
        finally:
            gc.callbacks.remove(self.record_gc)

    @contextmanager
    def phase(self, result):
        start_rss,_=rss()
        from_gc=len(self.completed)
        wall,cpu=time.perf_counter_ns(),time.process_time_ns()
        try:
            yield
        finally:
            end_wall,end_cpu=time.perf_counter_ns(),time.process_time_ns()
            current,lifetime_peak=rss()
            gcs=self.completed[from_gc:]
            result.update(wall_ns=end_wall-wall,cpu_ns=end_cpu-cpu,rss_start_bytes=start_rss,
                rss_end_bytes=current,process_lifetime_peak_rss_bytes=lifetime_peak,
                gc_collections_by_generation=[sum(x[0]==g for x in gcs) for g in range(3)],
                gc_wall_ns=sum(x[1] for x in gcs),gc_cpu_ns=sum(x[2] for x in gcs),
                gc_collected=sum(x[3] for x in gcs),gc_uncollectable=sum(x[4] for x in gcs))


def outcome(folder, report):
    commits={}
    for commit in report:
        ref=Path(commit['commit'])
        need(ref.resolve()==ref and ref.is_relative_to(folder) and ref.name=='commit.json',
             'BENCHMARK_BUCKET_COMMIT_BOUNDARY')
        row=json.loads(ref.read_bytes())
        physical={}
        for name,f in sorted(row['files'].items()):
            p=Path(f['path'])
            need(p.resolve()==p and p.parent==ref.parent and p.suffix=='.parquet'
                 and p.stat().st_size==f['bytes'] and digest(p)==f['sha256'],'BUCKET_PHYSICAL_PIN_DRIFT')
            physical[name]=dict(bytes=f['bytes'],sha256=f['sha256'])
        key=row['period'],row['bucket']
        need(key not in commits,'DUPLICATE_WORKLOAD_BUCKET')
        commits[key]=dict(keys=row['keys'],states=row['states'],key_sha256=row['key_sha256'],
                          typed_rows_sha256=row['typed_rows_sha256'],parquet=physical)
    return commits


def variance(trials):
    summarized={}
    for arm in ('A','B'):
        group=[t for t in trials if t['arm']==arm]
        def stats(xs):
            return dict(median=statistics.median(xs),minimum=min(xs),maximum=max(xs))
        summarized[arm]=dict(n=len(group),wall_ns=stats([g['trial']['wall_ns'] for g in group]),
            cpu_ns=stats([g['trial']['cpu_ns'] for g in group]),
            gc_ns=stats([g['trial']['gc_wall_ns'] for g in group]),
            end_rss_bytes=stats([g['trial']['rss_end_bytes'] for g in group]))
    return summarized


def run(work, out, *, rss_cap=4<<30, output_cap=64*MIB, reserve=8<<30):
    need(len(work.scope)==2 and len(set(work.scope))==2,'TWO_DISTINCT_ORDERED_BUCKETS')
    need(out.is_absolute() and out.resolve()==out and out.parent.is_dir() and not out.exists(),
         'NEW_EXCLUSIVE_BENCHMARK_ROOT')
    need(shutil.disk_usage(out.parent).free>=reserve+output_cap,'BENCHMARK_RESERVE_BEFORE_PREPARE')
    out.mkdir()
    meter=Meter()
    initial=settings()
    warm={}
    partial={}
    results=[]
    fixed=None
    try:
        with meter.tracing():
            with meter.phase(warm):
                shared=work.prepare()
            need(warm['process_lifetime_peak_rss_bytes']<=rss_cap,'PREPARE_RSS')
            for pair, order in enumerate(ORDERS,1):
                for arm in order:
                    folder=out/f'{pair:02d}-{arm}'
                    folder.mkdir()
                    partial={'arm':arm,'pair':pair,'trial':{},'reset':{}}
                    with meter.phase(partial['reset']):
                        gc.collect()
                    reports=[]
                    with meter.phase(partial['trial']):
                        with shared_heap() if arm=='B' else nullcontext():
                            partial['active_gc_thresholds']=gc.get_threshold()
                            partial['permanent_objects_at_entry']=gc.get_freeze_count()
                            for period,bucket in work.scope:
                                counts={}
                                need(shutil.disk_usage(out).free>=reserve,'BENCHMARK_DISK_RESERVE')

                                with meter.phase(counts):
                                    ref=work.produce(shared,period,bucket,folder)
                                reports.append(dict(period=period,bucket=bucket,commit=str(ref),metrics=counts))
                                partial['buckets']=reports
                                need(counts['process_lifetime_peak_rss_bytes']<=rss_cap,'BUCKET_RSS_LIMIT')
                    need(settings()==initial,'GC_SETTINGS_NOT_RESTORED')
                    actual=outcome(folder,reports)
                    need(tuple(actual)==work.scope,'FULL_COMMITTED_BENCHMARK_AXIS')
                    for item in reports:
                        bucket=actual[item['period'],item['bucket']]
                        item['keys']=bucket['keys']
                        item['physical_table_bytes']=sum(x['bytes'] for x in bucket['parquet'].values())
                    checks={}
                    with meter.phase(checks):
                        independent=work.verify(folder,actual)
                    partial.update(checks=checks,independent=independent)
                    need(checks['process_lifetime_peak_rss_bytes']<=rss_cap,'CHECK_RSS_LIMIT')
                    baseline=actual if fixed is None else fixed
                    need(actual==baseline,'BASELINE_CANDIDATE_CANONICAL_OR_PHYSICAL_MISMATCH')
                    fixed=baseline
                    root_bytes=sum(p.stat().st_size for p in out.rglob('*') if p.is_file())
                    need(root_bytes<=output_cap and shutil.disk_usage(out).free>=reserve,'BENCHMARK_OUTPUT_OR_RESERVE')
                    partial['root_output_bytes']=root_bytes
                    write(folder/'metrics.json',partial)
                    results.append(partial)
                    partial={}
        need(settings()==initial and len(results)==10,'MISSING_TRIAL_OR_GC_RESTORE')
        write(out/'SUMMARY.json',dict(status='BENCHMARK_COMPLETE',origin=work.origin,pid=os.getpid(),
             pair_order=list(ORDERS),scope=work.scope,supply_measured_once=warm,trials=results,
             summary=variance(results),scope_canonical_and_parquet_verified=True,effects=False))
    except BaseException as error:
        write(out/'FAILURE.json',dict(error=repr(error),observed_completed_trials=len(results),partial=partial,
            shared=warm,settings_before=initial,settings_after=settings(),effects=False))
        raise


if __name__=='__main__':
    from fixture import workload
    need(len(sys.argv)==2,'USAGE: benchmark.py exclusive-artificial-output-directory')
    dest=Path(sys.argv[1])
    need(dest.parent==HERE and dest.name.startswith('artificial-'),'ARTIFICIAL_OUTPUT_SCOPE')
    run(workload(),dest,rss_cap=1<<30,reserve=8<<30)
    print(json.dumps(dict(status='ARTIFICIAL_BENCHMARK_COMPLETE',pid=os.getpid(),summary=str(dest/'SUMMARY.json'))))
