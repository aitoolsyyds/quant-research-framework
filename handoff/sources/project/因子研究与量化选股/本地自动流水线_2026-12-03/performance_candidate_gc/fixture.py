"""Small artificial fixture for the A/B runner, with typed values and ordered repeated leaves."""
from fractions import Fraction
from hashlib import sha256
import gc
import json

import pyarrow as pa
import pyarrow.parquet as pq

from benchmark import Workload, digest, need, write

SCOPE=(('201104',0),('201105',0))
SOURCES=('annual','four_quarter')


def canonical(rows):
    return sha256(json.dumps(rows,sort_keys=True,separators=(',',':')).encode()).hexdigest()


def prepare():
    # Mimic a long-lived object index; every emitted row reads the same provider.
    return {i:{'returns':tuple(Fraction(j,7) for j in range(i,i+4)),
               'ordered_locators':[i*100+1,i*100+2,i*100+2,i*100+4]}
            for i in range(1,121)}


def produce(shared, period, bucket, out):
    dest=out/f'period={period}'/f'bucket={bucket:02d}'
    dest.mkdir(parents=True)
    rows=[]
    for native in sorted(shared):
        history=shared[native]
        garbage=[]
        garbage.append(garbage)
        for source in SOURCES:
            state='HELD' if native%13==0 else 'SOURCE_NULL' if native%11==0 else 'FINITE'
            total=sum(history['returns']) if source=='four_quarter' else history['returns'][-1]
            rows.append(dict(period=period,security=native,source=source,state=state,
                value=str(total) if state=='FINITE' else None,
                used=list(history['ordered_locators']) if source=='four_quarter' else history['ordered_locators'][-1:]))
    gc.collect(0)  # Deliberately collect cycles created inside the timed scope in both arms.
    table=pa.Table.from_pylist(rows)
    facts=dest/'facts.parquet'
    pq.write_table(table,facts,compression='zstd')
    replay=pq.read_table(facts).to_pylist()
    need(replay==rows,'FIXTURE_FULL_TYPED_ROUNDTRIP')
    counts={s:sum(x['state']==s for x in replay) for s in ('FINITE','HELD','SOURCE_NULL')}
    commit=dest/'commit.json'
    write(commit,dict(period=period,bucket=bucket,keys=len(rows),states=counts,
                     key_sha256=canonical([[x[k] for k in ('period','security','source')] for x in rows]),
                     typed_rows_sha256=canonical(rows),
                     files={'facts':dict(path=str(facts),bytes=facts.stat().st_size,sha256=digest(facts))}))
    return commit


def verify(out, all_commits):
    count=sample=0
    for period,bucket in SCOPE:
        facts=out/f'period={period}'/f'bucket={bucket:02d}'/'facts.parquet'
        data=pq.ParquetFile(facts).read().to_pylist()
        need(len(data)==240 and all((r['period'],r['security'],r['source'])==
             (period,i//2+1,SOURCES[i%2]) for i,r in enumerate(data)),'FIXTURE_FULL_KEY_AXIS')
        canonical_expected={('four_quarter',1):('FINITE','10/7',[101,102,102,104]),
                            ('annual',11):('SOURCE_NULL',None,[1104]),
                            ('four_quarter',13):('HELD',None,[1301,1302,1302,1304]),
                            ('annual',1):('FINITE','4/7',[104])}
        for r in data:
            k=r['source'],r['security']
            if k in canonical_expected:
                need((r['state'],r['value'],r['used'])==canonical_expected[k],'FIXTURE_LITERAL_NUMERIC')
                sample+=1
        count+=len(data)
    return dict(full_rows=count,independent_samples=sample)


def workload():
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    return Workload(prepare,produce,verify,SCOPE,'ARTIFICIAL')
