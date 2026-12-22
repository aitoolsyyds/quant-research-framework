"""Exact future REAL execution for the frozen 32 History2 keys, no labels or efficacy."""
import argparse
import hashlib
import json
from datetime import date
from decimal import Decimal
from fractions import Fraction
from pathlib import Path
import os
import resource
import shutil
import sys
import traceback
from types import ModuleType

import pyarrow as pa

from history2 import calculate,history_components,require
from make_plan import H,CTL


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def pin(p):
    b=p.read_bytes()
    return dict(path=str(p),bytes=len(b),sha256=digest(b)),b


def verify(expected):
    path=Path(expected['path'])
    p,b=pin(path)
    require(p==expected and path==path.resolve(),'EXACT_FROZEN_CONTROL')
    return b


def load_public(pin,n):
    mod=ModuleType(n)
    mod.__file__=pin['path']
    exec(compile(verify(pin),pin['path'],'exec'),mod.__dict__)
    return mod


def load_service(plan):
    old=sys.modules.get('history_provider')
    sys.modules['history_provider']=load_public(plan['code']['provider'],'_d83_pinned_D81_provider')
    try:
        return load_public(plan['code']['prepared'],'_d83_pinned_D81_prepare')
    finally:
        if old is None:sys.modules.pop('history_provider',None)
        else:sys.modules['history_provider']=old


def authorized(path,sha):
    require(path.parent==CTL and path.resolve()==path and path.stat().st_size<=65536,'CONTROLLER_RECEIPT_LOCATION')
    p,body=pin(path)
    require(p['sha256']==sha,'EXACT_CONTROLLER_RECEIPT_SHA')
    r=json.loads(body)
    require(r['status']=='D83_EXACT_REAL32_HISTORY2_CALCULATION_RELEASED'
            and r['effect_authorized'] is False and r['label_authorized'] is False,'EXACT_CALCULATION_ONLY_SCOPE')
    manifest,body=pin(H/'delivery_manifest.json')
    require(manifest['sha256']==r['delivery_manifest_sha256'],'EXACT_D83_MANIFEST_SHA')
    m=json.loads(body)
    for k in ('history2.py','make_plan.py','run.py'):
        verify(m['members'][k])
    plan=m['members']['history2_plan.json']
    require(plan['sha256']==r['history2_plan_sha256'],'EXACT_D83_TARGETS_AND_READSET')
    x=json.loads(verify(plan))
    y=json.loads(verify(x['prepared_readset']))
    require(x['caps']==r['caps']==y['caps'] and r['expected_keys']==x['expected_raw_output_keys']==32
       and r['prepared_objects']==535 and r['source_reads']==0 and r['prepared_bytes']==39140529,
       'EXACT_D83_OUTPUT_AND_BODY_BUDGET')
    a=json.loads(verify(x['D82_acceptance']))
    require(a['status']=='PASS_D82_EXACT535_INPUT_READ_LEDGER_AND69_NODE_METADATA_ONLY','PARENT_PREPARED_ACCEPTANCE')
    return r,p,x,y


def rss():
    amount=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return amount if os.uname().sysname=='Darwin' else amount*1024


def payload(obj):
    def encode(x):
        if isinstance(x,(Decimal,Fraction,date)):return str(x)
        raise TypeError(str(type(x)))
    return (json.dumps(obj,ensure_ascii=False,separators=(',',':'),default=encode)+'\n').encode()


def pack_anchor(rows):
    """Lossless set compression for repeated full-pool evidence across output rows."""
    by_source={}
    row_packs=[]
    for row in rows:
        by_source.setdefault(row['source_id'],[]).append(row)
    shared={}
    for source, group in by_source.items():
        common=set.intersection(*(set(r['input_locators']) for r in group))
        shared[source]=sorted(common)
        for row in group:
            row_packs.append(dict(row,input_locators=sorted(set(row['input_locators'])-common),
                                  shared_locator_set=source))
    return dict(layout='SHARED_INPUT_LOCATORS_PLUS_ROW_DELTA_V1',shared_input_locators=shared,rows=row_packs)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--release',type=Path,required=True)
    parser.add_argument('--release-sha256',required=True)
    parser.add_argument('--out',type=Path,required=True)
    args=parser.parse_args()
    r,p,plan,input_plan=authorized(args.release,args.release_sha256)
    out=args.out
    c=plan['caps']
    require(out.resolve()==out and out.parent==H and not out.exists() and not out.is_symlink()
            and shutil.disk_usage(H).free>=c['disk_reserve_bytes']+c['output_bytes'],'EXCLUSIVE_OUTPUT_AND_RESERVE')
    pa.set_cpu_count(c['threads'])
    pa.set_io_thread_count(c['threads'])
    math=history_components(plan['code'])
    service=load_service(plan)
    out.mkdir()
    def total():
        return sum(f.stat().st_size for f in out.iterdir() if f.is_file())
    def write(name,obj):
        b=payload(obj)
        require(total()+len(b)<=c['output_bytes'],'EXACT_OUTPUT_CAP')
        dest=out/name
        temp=out/(name+'.pending')
        with temp.open('xb') as f:f.write(b)
        temp.rename(dest)

    def checkpoint(period,rows):
        require(rss()<=c['rss_bytes'],'POST_ANCHOR_RSS')
        write(period+'.json',pack_anchor([q for q in rows if q['period_id']==period]))
        print('D83_ANCHOR_COMMITTED',period,rss(),flush=True)

    with (out/'read_ledger.jsonl').open('x') as log:
        reader=service.BoundReader(c,log)
        service.event(log,dict(status='STARTED_D83_REAL_INPUT',pid=os.getpid(),receipt=p,calculation_scope=32))
        print('STARTED_D83_REAL_INPUT',os.getpid(),flush=True)
        try:
            provider=service.collect(input_plan,reader,log)
            rows,diagnostics=calculate(provider,plan,math,checkpoint=checkpoint)
            write('results.json',dict(status='D83_CALCULATION_ONLY_PENDING_INDEPENDENT_QA',keys=len(rows),
                anchor_parts=list(plan['anchors']),reference_node_accounting=diagnostics,actual_publication_claim=False,
                prepared_reads=reader.total,objects=len(reader.seen),peak_rss_bytes=rss(),original_source_reads=0,
                label_effect_calls=0))
        except BaseException:
            service.event(log,dict(status='FAILED_RETAINED',prepared_reads=reader.total,
                                   unique_read_attempts=len(reader.seen),traceback=traceback.format_exc(),auto_retry=False))
            raise


if __name__=='__main__':
    main()
