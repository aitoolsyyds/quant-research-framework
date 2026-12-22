"""Public scheduling candidate. This module has no real-wave command."""

from hashlib import sha256
from pathlib import Path
import json
import re
import shutil

HERE = Path(__file__).resolve().parent
SOURCE = HERE.parent / 'A_MONTH61输入状态守卫与批次调度_v86/dispatch_bucket08.py'
SOURCE_SHA = 'c901cf007cc0c9daa9972d3fa210754d16b09a4c8424aede7869fd426dfeef38'
GIB = 2**30
MIB = 2**20
RESOURCE_VERSION = 'MONTH61_EXECUTION_CONCURRENCY_V2_CANDIDATE'


def require(condition, message):
    if not condition:
        raise ValueError(message)


def select_limit(plan, index, comparison, resource=None):
    """Check the proposed separation of the frozen plan from execution capacity."""
    require(plan['process_limit'] == 2, 'FROZEN_PLANNING_DEFAULT')
    require((plan['rss_cap'],plan['threads_per_process'],plan['year_output_cap'],plan['reserve_disk'])
            == (2*GIB,2,64*MIB,8*GIB), 'BASE_WORKER_RESOURCES')
    parallel=index['max_parallel_processes']
    require(type(parallel) is int and parallel in (2,4), 'NO_UNBOUNDED_PRODUCER_COUNT')
    require(comparison['production_parallel']==parallel and comparison['max_parallel_comparators']==1
            and comparison['effects'] is index['effect_authorized'] is False
            and index['comparison']['automatic_numeric_comparison_authorized'] is True
            and index['comparison']['max_parallel']==1
            and index['comparison']['efficacy'] is False
            and index['comparison']['mode']=='SERIAL_AFTER_COMPLETE_YEAR'
            and comparison['caps']==dict(encoded=32*MIB,arrow=256*MIB,control=64*MIB,rss=GIB,output=64*MIB)
            and comparison['threads']==2 and comparison['disk_reserve']==8*GIB, 'ONE_SERIAL_COMPARATOR')
    if parallel==4:
        require(resource is not None and resource['version']==RESOURCE_VERSION
                and resource['wave_plan']==index['wave_plan']==comparison['production_plan']
                and resource['maximum_production_processes']==4
                and resource['comparison_parallel']==1
                and resource['effects'] is False, 'EXACT_WAVE_SCOPED_RESOURCE_EXTENSION')
    return parallel


def output_paths(jobs, producer_root):
    """Reject ambiguous owners before any PTY is opened."""
    require(jobs and producer_root.is_absolute() and producer_root.resolve()==producer_root,'EXACT_OUTPUT_PARENT')
    seen_labels=set()
    seen_paths=set()
    for job in jobs:
        label=job['year']
        argv=job['argv']
        require(re.fullmatch(r'\d{2}_\d{4}',label) and label not in seen_labels,'DUPLICATE_OR_INVALID_YEAR')
        require(argv.count('--run-dir')==1 and argv.index('--run-dir')+1<len(argv),'EXACT_CHILD_RUN_DIR')
        path=Path(argv[argv.index('--run-dir')+1])
        require(path.parent==producer_root and path==path.resolve() and path not in seen_paths and not path.exists(),
                'DUPLICATE_NONCANONICAL_OR_EXISTING_RUN_DIR')
        seen_labels.add(label)
        seen_paths.add(path)
    return seen_paths


def minimum_free_bytes(parallel):
    require(type(parallel) is int and parallel in (2,4),'NO_UNBOUNDED_PRODUCER_COUNT')
    return 8*GIB+parallel*64*MIB


def baseline_source():
    raw=SOURCE.read_bytes()
    require(sha256(raw).hexdigest()==SOURCE_SHA,'FROZEN_A86_SOURCE_DIGEST')
    return raw.decode()


def proposed_source(original):
    before='def dispatch(jobs,directory):'
    after='def dispatch(jobs,directory,*,max_parallel=2):'
    bound='while pending and len(active)<2:'
    require(original.count(before)==original.count(bound)==1,'EXACT_A86_SCHEDULER_CHANGE_ANCHORS')
    return original.replace(before,after).replace(bound,'while pending and len(active)<max_parallel:')


def scheduler_runtime(proposed=True):
    original=baseline_source()
    source=proposed_source(original) if proposed else original
    ns={'__name__':'_a123_public_test_a86', '__file__':str(SOURCE)}
    exec(compile(source,str(SOURCE),'exec'),ns)
    return ns['dispatch']


def dispatch_artificial(jobs, directory, producer_root, fixture_program, parallel, *, baseline=False):
    """Exercise the proposed change without accepting real annual commands."""
    require(type(parallel) is int and parallel in (2,4),'NO_UNBOUNDED_PRODUCER_COUNT')
    require(all(len(j['argv'])>=4 and Path(j['argv'][3])==fixture_program
                and j.get('origin')=='ARTIFICIAL' for j in jobs),'PUBLIC_FIXTURE_ONLY')
    require(not directory.exists(),'EXISTING_WAVE_USE_EXPLICIT_RECOVERY')
    require(shutil.disk_usage(producer_root).free>=minimum_free_bytes(parallel),'WAVE_DISK_RESERVE')
    output_paths(jobs,producer_root)
    dispatch=scheduler_runtime(not baseline)
    if baseline:
        require(parallel==2,'FROZEN_BASELINE_TWO_ONLY')
        return dispatch(jobs,directory)
    return dispatch(jobs,directory,max_parallel=parallel)
