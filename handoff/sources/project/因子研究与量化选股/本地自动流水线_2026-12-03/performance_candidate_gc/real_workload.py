"""Bridge for a separately adopted benchmark run. This module has no execution CLI."""
import gzip
import json
from collections import Counter
from datetime import datetime
from fractions import Fraction
from io import BytesIO
from pathlib import Path
import sys

from benchmark import HERE, Workload, need, write

P=HERE.parent
ADAPTER=P/'adapters'


def build(scope, out):
    """Construct the exact 201104/201105 workload while keeping the production entry read-only."""
    need(scope['status']=='FROZEN_REAL_GC_BENCHMARK_SCOPE_NOT_RELEASED'
         and scope['effects'] is False and scope['real_benchmark_started'] is False,
         'FROZEN_PREBENCHMARK_SCOPE')
    sys.path.insert(0,str(ADAPTER))
    try:
        from entry import config, fiscal_context
        from check_fiscal import checked, comparator
        policy=scope['policy']
        _,policy=config(policy['path'],policy['sha256'],execution=False)
        need(policy['adapter_controls']==scope['frozen_controls'],'REGISTERED_CODE_DRIFT')
        periods=[v['period'] for v in scope['scope']]
        coords=tuple((v['period'],v['bucket']) for v in scope['scope'])
        need(coords==(('201104',0),('201105',0)),'EXACT_PRESPECIFIED_TWO_BUCKETS')
        batch,old,runtime,plans,_,frozen=fiscal_context(policy,periods,execution=False)
        code,partition,schema,wire=comparator(policy)
    finally:
        sys.path.pop(0)
    expected_base={p['period']:{k:p[k] for k in ('keys','states','key_sha256','typed_rows_sha256','parquet')}
                   for p in scope['scope']}
    subset={}
    for month,bucket in coords:
        plan=plans[month]
        ids=runtime.provider.bucket.layout(plan)[bucket]
        need(len(ids)*len(plan['sources'])==expected_base[month]['keys'],'EXACT_PRODUCER_KEYS')
        subset[month]=dict(plan,targets=list(ids))
    answers={}

    def prepare():
        import pyarrow as pa
        pa.set_cpu_count(2)
        pa.set_io_thread_count(2)
        # Reuse D111's unmodified full two-month provider, once per benchmark.
        with (out/'source_reads.jsonl').open('x') as log:
            def event(item):
                log.write(json.dumps(item,ensure_ascii=False)+'\n')
                log.flush()
            reader=runtime.provider.d92.PreparedReader(runtime.pins,event,old.CAPS['prepared_bytes'])
            ready=batch.prepare(old,runtime,plans,reader,'REAL')
            need(len(reader.seen)==709 and reader.bytes==350760923,'EXACT_ONCE_SHARED_PROVIDER')
            event(dict(event='BENCHMARK_PREPARED_ONCE',objects=len(reader.seen),bytes=reader.bytes))
        return ready

    def produce(shared, month, bucket, folder):
        prev=runtime.samples
        try:
            runtime.samples=runtime.sample_by_month[month]
            dest=folder/f'period={month}'
            dest.mkdir()
            result=batch.write_month(old,runtime,subset[month],shared,'REAL',dest,folder,lambda _:None,0)
            need(len(result['buckets'])==1 and result['keys']==expected_base[month]['keys'],'ONE_BUCKET_RESULT')
            return Path(result['buckets'][0]['path'])
        finally:
            runtime.samples=prev

    def load_answers(month,bucket):
        descriptor=frozen['independent_ready'][month]
        ready=json.loads(checked(descriptor))
        proof=ready['months'][month]
        with gzip.GzipFile(fileobj=BytesIO(checked(proof['expected_rows']))) as data:
            plain=data.read((32<<20)+1)
        need(len(plain)<=32<<20,'BOUNDED_PRESPECIFIED_EXPECTED_DECODE')
        parsed=[json.loads(line) for line in plain.splitlines()]
        need(len(parsed)==proof['keys']==2916,'FULL_PREDECLARED_MONTH_SAMPLE')
        return {key(r):r for r in parsed if int(r['security_id'].split(':')[1])%64==bucket}

    def key(row):
        return tuple(row[k] for k in ('source_id','security_id','period_id','signal_available_at'))

    def verify(folder, actual):
        results={}
        for month,bucket in coords:
            need(actual[month,bucket]==expected_base[month],'PILOT_WIRE_OR_PHYSICAL_BYTES_CHANGED')
            if month not in answers:
                answers[month]=load_answers(month,bucket)
            items=answers[month]
            need(len(items)==162,'RETAIN_FIXED_INDEPENDENT_BUCKET_SAMPLE')
            depth=0
            class Witness(partition):
                def rows(self):
                    nonlocal depth
                    for r in super().rows():
                        if r['state']=='FINITE':
                            dates={d['reportperiod'] for d in r['used']
                                   if d.get('reportperiod') and (d.get('source_ref') or {}).get('used_versions')}
                            depth=max(depth,len(dates))
                        yield r

            # Only the fixed 64-bucket enumeration is reduced. Retain the existing
            # independently written C107 full-row and locked numeric assertions.
            def selected_buckets(n):
                need(n==64,'EXACT_FROZEN_COMPARATOR_ITERATION_SITE')
                return (bucket,)
            plan={'decision_at':subset[month]['decision_at'],'total_keys':expected_base[month]['keys']}
            env=dict(__builtins__=__builtins__,json=json,checked=checked,range=selected_buckets,
                     OUT=folder/f'period={month}',period=month,expected=items,
                     plan=plan,schema=schema,wire=wire,Partition=Witness,key=key,
                     Fraction=Fraction,datetime=datetime,sources=set(wire),natives=set(subset[month]['targets']),
                     seen=set(),compared=set(),states=Counter(),differences=Counter(),examples=[],
                     exact=0,tolerant=0,version_occurrences=0)
            exec(code,env)
            r=env['result']
            need(r['difference_count']==0 and r['independent_cases']==162 and r['keys']==7128,
                 'REAL_REUSED_INDEPENDENT_SAMPLE_OR_STRUCTURE')
            need(depth>=4,'REAL_LONG_DEPENDENCY_WITNESS_REQUIRED')
            results[month]=dict(keys=r['keys'],samples=r['independent_cases'],
                exact=r['finite_exact_matches'],tolerant=r['finite_tolerance_matches'],
                difference_count=r['difference_count'],max_distinct_report_periods=depth,
                used_version_occurrences=r['used_version_occurrences_checked'])
        return results
    return Workload(prepare,produce,verify,coords,'REAL')
