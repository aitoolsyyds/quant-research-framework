"""Recheck only archived input keys, values, and clock restrictions. Read no outcomes."""
from collections import Counter
import re
from research_v3 import (M, PLAN, ROOT, TASKS, check, external_output_lock, guard,
                         read, sha, workflow, write)
from normalize import connect
from pathlib import Path


def audit():
    check(read(TASKS)==workflow(), 'V3.0 registry')
    summary = PLAN / '首批研究核验-v1/汇总.json'
    check(sha(summary)=='8dd003dc40c3f2c6da6dbf2c194d6e0d7aa307e4f44dbe752442b988daa93fae','reference drift')
    info = read(summary)
    index = Path(info['index']['path'])
    guard(index)
    check(sha(index)==info['index']['sha256'], 'index drift')
    wanted = {b:r['factor'] for r in read(TASKS)['tasks']['input'] for b in r['review_batches']}
    counts = {}
    receipts = {}
    with connect() as db:
        rows = db.execute('select batch_id,source,month,result,result_sha256,value_column,keys_path,keys_sha256,'
                          'keys,numeric,missing,planned_version,research_version from read_parquet(?) order by batch_id',
                          [str(index)]).fetchall()
        for batch, source, month, path, digest, field, keys, key_digest, n, a, b, planned, used in rows:
            check(wanted.pop(batch)==source and batch.startswith(month) and re.fullmatch('[a-z_]+',field),batch)
            for f,h in ((path,digest),(keys,key_digest)):
                guard(f)
                check(sha(Path(f))==h, 'hash '+f)
            actual = db.execute(f"""with r as (select * from read_parquet(?)),
                k as (select security_id, observation_date, cutoff_utc from read_parquet(?)),
                delta as ((select security_id, observation_date, cutoff_utc from r except all select * from k)
                    union all (select * from k except all select security_id, observation_date, cutoff_utc from r))
                select count(*),count({field}),count(*)-count({field}),count(distinct (security_id,observation_date)),
                count(*) filter(where source_id is distinct from ? or release_state is distinct from 'HELD_CLOCK'
                or substr(observation_date,1,7) is distinct from ? or not isfinite({field})),
                (select count(*) from delta) from r""",[path,keys,source,month]).fetchone()
            check(actual==(n,a,b,n,0,0),f'{batch}: {actual} vs {n,a,b}')
            counts.setdefault(source, Counter()).update(batches=1,keys=n,numeric=a,missing=b,other_version=int(planned!=used))
            receipts[batch]=dict(result=digest,keys=key_digest,formal=False)
    check(not wanted and len(receipts)==528, 'incomplete archive')
    for key in ('keys','numeric','missing'):
        check(sum(c[key] for c in counts.values())==info['totals'][key],key)
    return dict(workflow=sha(TASKS),review_code=sha(Path(__file__)),index=sha(index),totals=counts,
                checks='archived file hash, ID/date/cutoff keys, counts, finite values, held state',
                decision='HELD_CLOCK',formal_accepted=0,receipts=receipts)


if __name__=='__main__':
    guard(M)
    with external_output_lock(M/'V3.0.lock'):
        data=audit()
        out=M/('V3.0首批复核-'+data['review_code'][:12]+'.json')
        if not out.exists():
            write(out,data)
        check(read(out)==data,'audit drift')
        print(out,sha(out),data['totals'])
