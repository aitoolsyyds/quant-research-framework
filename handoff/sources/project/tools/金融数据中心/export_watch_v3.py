"""Immutable research export from a prechecked, independently pinned T7 observation pool."""
from pathlib import Path
import argparse
import hashlib
import json
import os
from tempfile import TemporaryDirectory

from research_v3 import (M, ROOT, TASKS, MOM, GP, ROC, NATR, VARIANTS, observation,
                         check, clock, read, guard, sha, workflow, external_output_lock)

BASE = ROOT/'因子历史库/研究与榜单/V3.0'


def encode(obj):
    return json.dumps(obj, ensure_ascii=False, allow_nan=False, sort_keys=True).encode()


def unique(pairs):
    check(len(dict(pairs)) == len(pairs), 'duplicate field')
    return dict(pairs)


def export(pool, digest, *, line, as_of, source_version):
    guard(pool)
    check(pool.resolve()==pool and pool.is_relative_to(BASE/'输入'), 'T7 research input only')
    check(read(TASKS)==workflow(), 'task drift')
    raw = pool.read_bytes()
    check(hashlib.sha256(raw).hexdigest()==digest, 'input changed')
    data = json.loads(raw, object_pairs_hook=unique)
    check(set(data)=={'line','as_of','source_version','expected_ids','rows','purpose'}, 'fields')
    check((data['line'],data['as_of'],data['source_version'],data['purpose'])==
          (line,as_of,source_version,'research_only'), 'snapshot')
    ids,rows = data['expected_ids'],data['rows']
    check(isinstance(rows,list) and isinstance(ids,list) and len(rows)==len(ids)==len(set(ids))
          and set(ids)=={r['security_id'] for r in rows},'pool incomplete')
    fields = {'security_id','ticker','available_at','excluded',NATR}
    fields.update([MOM,GP] if line=='long' else [ROC])
    for row in rows:
        check(set(row)<=fields,'unexpected input or future label')
        check(row.get('excluded') is None or
              (type(row['excluded']) is str and row['excluded'].strip()),'exclusion')
    results = observation(line,as_of,source_version,rows)
    fingerprint = dict(source_version=source_version, line=line, as_of=as_of,
                       task=sha(TASKS), adapter=sha(Path(__file__)), input_sha256=digest, source=str(pool))
    tag = hashlib.sha256(encode(fingerprint)).hexdigest()
    parent = BASE/'观察'/line/clock(as_of).date().isoformat()
    out = parent/tag
    guard(out)
    check(out.resolve()==out,'symlink')
    files = {}
    for name in VARIANTS[line]:
        files[name+'.json']=encode(results[name]['preview'])
        files[name+'-全榜.json']=encode(dict(full=results[name]['full'],excluded=results[name]['excluded']))
    files['来源.json']=encode(dict(fingerprint,
                                 files={k:hashlib.sha256(v).hexdigest() for k,v in files.items()}))
    with external_output_lock(M/'V3.0观察.lock'):
        guard(out)
        if not out.exists():
            parent.mkdir(parents=True,exist_ok=True)
            with TemporaryDirectory(dir=parent) as staging:
                temp = Path(staging)/'batch'
                temp.mkdir()
                for name,value in files.items():
                    with (temp/name).open('xb') as f:
                        f.write(value)
                        f.flush()
                        os.fsync(f.fileno())
                guard(temp)
                check(sha(pool)==digest and sha(TASKS)==fingerprint['task'],'input or plan drift')
                temp.rename(out)
        check(set(files)=={f.name for f in out.iterdir()} and
              all(not (out/k).is_symlink() and (out/k).read_bytes()==v for k,v in files.items()),'output drift')
    return out


if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('pool',type=Path)
    parser.add_argument('digest')
    parser.add_argument('--line',required=True,choices=VARIANTS)
    parser.add_argument('--as-of',required=True)
    parser.add_argument('--source-version',required=True)
    print(export(**vars(parser.parse_args())))
