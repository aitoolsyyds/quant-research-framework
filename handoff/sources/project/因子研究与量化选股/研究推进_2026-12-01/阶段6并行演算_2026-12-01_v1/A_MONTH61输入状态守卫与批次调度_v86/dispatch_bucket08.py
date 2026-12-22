"""Run released A85 bucket08 years using two native PTY children at most."""
import argparse
from collections import deque
import errno
from hashlib import sha256
import json
import os
from pathlib import Path
import pty
import selectors
import subprocess
import time


HERE=Path(__file__).resolve().parent
A85=HERE.parent/'A_MONTH61桶08余13年生产计划_v85'/'remaining_13_bucket08.json'
A85_SHA='4926144e98276ff1b0c62e2dbcf9e9d0e53e6bc63fa761615d4e311b183193a8'
A84=HERE.parent/'A_MONTH61预检与全价量缓存接入_v84'
CTL=HERE.parents[2]/'中控'/'新中控接手_2026-12-01'
TWO_THREADS=dict(OPENBLAS_NUM_THREADS='2',OMP_NUM_THREADS='2',POLARS_MAX_THREADS='2')


def is_digest(value):
    return isinstance(value,str) and len(value)==64 and all(c in '0123456789abcdef' for c in value)


def check_release(plan,release):
    required=plan['release_fields']
    differences=[key for key,expected in required.items()
                 if key!='independent_expectations_sha256' and release.get(key)!=expected]
    if differences:
        raise ValueError(f'{plan["year"]} authenticated scope differs on {differences}')
    if not is_digest(release.get('independent_expectations_sha256')):
        raise ValueError(f'{plan["year"]} missing independent expectation SHA')


def read_jobs(paths):
    blob=A85.read_bytes()
    if sha256(blob).hexdigest()!=A85_SHA:
        raise ValueError('Frozen A85 plan changed')
    plans={p['year']:p for p in json.loads(blob)['serialized_year_plans']}
    jobs={}
    verified={}
    for path in paths:
        if not path.is_absolute() or path.resolve()!=path or path.parent!=CTL:
            raise ValueError(f'Expected exact controller release path: {path}')
        raw=path.read_bytes()
        release=json.loads(raw)
        year=release['year']
        if year in jobs or year not in plans:
            raise ValueError(f'Unexpected or duplicate year: {year}')
        plan=plans[year]
        check_release(plan,release)
        argv=list(plan['execution_argv'])
        argv[argv.index('--release')+1]=str(path)
        if Path(argv[3])!=A84/'thinrunner.py':
            raise ValueError('Non-A84 calculation entrypoint')
        for key in ('batch_plan','prepared_manifest'):
            item=release[key]
            candidate=Path(item['path'])
            if candidate not in verified:
                body=candidate.read_bytes()
                verified[candidate]=(len(body),sha256(body).hexdigest())
            if verified[candidate]!=(item['bytes'],item['sha256']):
                raise ValueError(f'{year} changed {key}')
        for name,key in (('thinrunner.py','launcher_sha256'),('commit_guard.py','verifier_sha256'),
                         ('batch_axis.py','batch_axis_code_sha256'),('runtime_config.json','runtime_config_sha256')):
            candidate=A84/name
            if candidate not in verified:
                body=candidate.read_bytes()
                verified[candidate]=(len(body),sha256(body).hexdigest())
            if verified[candidate][1]!=release[key]:
                raise ValueError(f'{year} changed {name}')
        signature=sha256(raw).hexdigest()
        jobs[year]=dict(year=year,argv=argv,cwd=str(A84),release=str(path),release_sha256=signature,
                        env={**TWO_THREADS,'A73_FIRST_YEAR_RELEASE_SHA256':signature})
    return [jobs[k] for k in sorted(jobs)]


def log_event(event):
    print(json.dumps(event,ensure_ascii=False,sort_keys=True),flush=True)


def dispatch(jobs,directory):
    """Read each child terminal once, keep logs and report actual child exit codes."""
    directory.mkdir()
    pending=deque(jobs)
    active={}
    results=[]
    high_water=0
    with selectors.DefaultSelector() as watch:
        try:
            while pending or active:
                while pending and len(active)<2:
                    job=pending.popleft()
                    year=job['year']
                    master,slave=pty.openpty()
                    terminal=os.ttyname(slave)
                    log=(directory/f'native_{year}.log').open('xb',buffering=0)
                    try:
                        child=subprocess.Popen(job['argv'],cwd=job['cwd'],stdin=subprocess.DEVNULL,
                              stdout=slave,stderr=slave,env={**os.environ,**job['env']})
                    except BaseException:
                        os.close(master)
                        log.close()
                        raise
                    finally:
                        os.close(slave)
                    active[master]=(child,log,job,terminal,time.monotonic())
                    watch.register(master,selectors.EVENT_READ)
                    high_water=max(high_water,len(active))
                    log_event(dict(event='native_start',year=year,pid=child.pid,pty=terminal,active=len(active)))
                for key,_ in watch.select():
                    master=key.fd
                    child,log,job,terminal,started=active[master]
                    try:
                        chunk=os.read(master,65536)
                    except OSError as error:
                        if error.errno!=errno.EIO:
                            raise
                        chunk=b''
                    if chunk:
                        log.write(chunk)
                        continue
                    code=child.wait()
                    watch.unregister(master)
                    os.close(master)
                    log.close()
                    del active[master]
                    item=dict(year=job['year'],pid=child.pid,pty=terminal,exit=code,
                              wall_s=time.monotonic()-started,log=log.name,
                              release=job.get('release'),release_sha256=job.get('release_sha256'),
                              argv=job['argv'])
                    results.append(item)
                    (directory/f'exit_{job["year"]}.json').write_text(json.dumps(item,indent=2)+'\n')
                    log_event(dict(event='native_exit',year=job['year'],pid=child.pid,exit=code))
        finally:
            for master,(child,log,_,_,_) in active.items():
                if child.poll() is None:
                    child.terminate()
                    try:
                        child.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        child.kill()
                        child.wait()
                os.close(master)
                log.close()
    result=dict(results=sorted(results,key=lambda r:r['year']),max_concurrent_children=high_water,
                automatic_retries=0)
    (directory/'scheduler_result.json').write_text(json.dumps(result,indent=2)+'\n')
    return result


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--logs',type=Path,required=True)
    parser.add_argument('--check',action='store_true')
    parser.add_argument('releases',nargs='+',type=Path)
    args=parser.parse_args()
    jobs=read_jobs(args.releases)
    if args.check:
        log_event(dict(jobs=jobs,max_concurrent_children=2,children_started=0))
        return
    logs=args.logs.resolve()
    if logs.parent!=HERE:
        raise ValueError('Use a new logs directory inside A86')
    result=dispatch(jobs,logs)
    raise SystemExit(1 if any(x['exit'] for x in result['results']) else 0)


if __name__=='__main__':
    main()
