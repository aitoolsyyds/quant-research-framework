"""V3.1 current-only preflight for the frozen research-watch-v3 exporter."""
import argparse
import json
import hashlib
from datetime import datetime, timezone
from pathlib import Path

import export_watch_v3 as writer
from research_v31 import M, TASKS, GP, MOM, ROC, NATR, registry, guard, sha, check, clock

PROOFS=M/'V3.1当期资格'


def validate(pool,proof,*,line,as_of,source_version,now):
    cut=clock(as_of)
    check(cut<=now and line in ('long','short'),'future decision or unknown line')
    expect=(line,as_of,source_version)
    check(set(proof)=={'line','as_of','source_version','scope','input_sha256','tasks',
                       'universe_complete','records','valid_until','evidence_sha256'},'proof fields')
    check(proof['scope']=='current' and proof['universe_complete'] is True and
          cut<=now<clock(proof['valid_until']),'scope or stale evidence')
    for data in (proof,pool):
        check((data['line'],data['as_of'],data['source_version'])==expect,'plan')
    records=proof['records']
    ids=pool['expected_ids']
    check(isinstance(records,dict) and records and len(ids)==len(set(ids))==len(pool['rows'])
          and set(records)==set(ids)=={r['security_id'] for r in pool['rows']},'census')
    factors=(MOM,GP) if line=='long' else (ROC,)
    for row in pool['rows']:
        sid=row['security_id']
        e=records[sid]
        check(set(e)=={'ticker','reason','signals','risk'} and e['ticker']==row['ticker']
              and e['reason']==row.get('excluded'),'reason or ticker mismatch')
        if e['reason'] is not None:
            check(isinstance(e['reason'],str) and e['reason'].strip()
                  and all(row.get(f) is None for f in (*factors,NATR)),'excluded value')
            continue
        check(isinstance(e['signals'],dict) and set(e['signals'])==set(factors),'signal set')
        def actual(item):
            check(set(item)=={'grade','actual_at'} and item['grade']=='A','restricted input')
            stamp=clock(item['actual_at'])
            check(stamp<=cut,'late evidence')
            return stamp
        check(all(row.get(f) is not None for f in factors) and
              max(actual(e['signals'][f]) for f in factors)==clock(row['available_at']),'missing or clock')
        if row.get(NATR) is not None:
            actual(e['risk'])


def pinned(p,digest,root):
    check(p.resolve()==p and p.is_relative_to(root),'source path')
    guard(p)
    raw=p.read_bytes()
    check(hashlib.sha256(raw).hexdigest()==digest,'receipt mismatch')
    return json.loads(raw,object_pairs_hook=writer.unique)


def deliver(pool,digest,proof,proof_sha,**expected):
    registry()
    inputs=pinned(pool,digest,writer.BASE/'输入')
    evidence=pinned(proof,proof_sha,PROOFS)
    check(evidence['tasks']==sha(TASKS) and evidence['input_sha256']==digest,'version drift')
    refs=evidence['evidence_sha256']
    check(isinstance(refs,dict) and refs,'evidence')
    for name,h in refs.items():
        p=Path(name)
        check(p.resolve()==p and p.is_relative_to(M) and p!=proof and p.is_file()
              and sha(p)==h,'source evidence')
    validate(inputs,evidence,now=datetime.now(timezone.utc),**expected)
    check(sha(proof)==proof_sha,'changed proof')
    return writer.export(pool,digest,**expected)


if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('pool',type=Path)
    parser.add_argument('digest')
    parser.add_argument('proof',type=Path)
    parser.add_argument('proof_sha')
    for arg in ('line','as-of','source-version'):
        parser.add_argument('--'+arg,required=True)
    print(deliver(**vars(parser.parse_args())))
