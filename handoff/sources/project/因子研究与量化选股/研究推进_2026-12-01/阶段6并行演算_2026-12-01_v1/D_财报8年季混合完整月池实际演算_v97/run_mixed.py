"""D97 release and output binding for frozen D94 mixed kernels and D93 buckets."""
import argparse
from functools import partial
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import shutil
import sys
import time
from types import SimpleNamespace

import pyarrow as pa

H=Path(__file__).resolve().parent
B=H.parent
PROJECT=B.parents[2]
CTL=B.parents[1]/'中控/新中控接手_2026-12-01'
D94=B/'D_财报8年季混合完整月池准备_v94'
B99=B/'B_财报8年季混合事前独立预期_v99'
RELEASE_PATH=CTL/'D97财报8年季混合完整月池实际计算放行_v1.json'
STATUS='D97_MIXED8_EXACT_FULLPOOL_REAL_IMPLEMENT_AND_CALCULATE_RELEASED'
D94_MANIFEST='fc0ec4c4761c530c7875271a69eb2be2cd417f56d5bb73343553425b2a767070'
CONTROL_CAP=64<<20


def need(value,reason):
    if not value:
        raise ValueError(reason)


def descriptor(path,body):
    return dict(path=str(path),bytes=len(body),sha256=hashlib.sha256(body).hexdigest())


def file_obj(path):
    raw=path.read_bytes()
    return descriptor(path,raw),json.loads(raw)


def bound(pin):
    p=Path(pin['path'])
    need(p.resolve()==p,'D97_EXACT_PATH')
    raw=p.read_bytes()
    need(pin==descriptor(p,raw),'D97_PIN_DRIFT:'+p.name)
    return raw


class ReadAudit:
    """Count conservative project control read bytes. B99 only permits readiness."""
    def __init__(self,ready):
        self.ready=ready
        self.prepared=set()
        self.control_bytes=0
        self.control_opens=0
        self.readiness_opens=0

    def __call__(self,event,args):
        if event!='open' or not isinstance(args[0],(str,bytes)):
            return
        path=Path(os.fsdecode(args[0])).resolve()
        if path.is_relative_to(B99):
            need(path==self.ready,'D97_INDEPENDENT_EXPECTATIONS_MUST_NOT_BE_OPENED')
            self.readiness_opens+=1
        if (args[2]&os.O_ACCMODE==os.O_WRONLY or path in self.prepared or not path.is_relative_to(PROJECT)
                or path.is_relative_to(PROJECT/'.venv-qlib') or path.is_relative_to(H)):
            return
        if path.is_file():
            self.control_opens+=1
            self.control_bytes+=path.stat().st_size
            need(self.control_bytes<=CONTROL_CAP,'D97_CONSERVATIVE_CONTROL_CAP')


def authorize(path,sha):
    need(path==RELEASE_PATH and path.resolve()==path,'D97_EXACT_RELEASE_PATH')
    audit=ReadAudit(B99/'EXPECTED_READY.json')
    sys.addaudithook(audit)
    release,r=file_obj(path)
    need(release['sha256']==sha and r['status']==STATUS and Path(r['output_directory'])==H,
         'D97_RELEASE_OR_OUTPUT_SCOPE')
    core=r['public_core_manifest']
    need(Path(core['path'])==D94/'delivery_manifest.json' and core['sha256']==D94_MANIFEST,'D97_CORE_PIN')
    members=json.loads(bound(core))['members']
    need(r['execution_plan']==members['execution_plan.json'],'D97_D94_EXECUTION_PLAN_PIN')
    plan=json.loads(bound(r['execution_plan']))
    worker=members['mixed.py']
    loader=importlib.util.module_from_spec(importlib.util.spec_from_file_location('_d97_d94',worker['path']))
    exec(compile(bound(worker),worker['path'],'exec'),loader.__dict__)
    b=loader.setup()
    need(all(plan[k]==v for k,v in b.plan.items()),'D97_D94_CALCULATOR_SCOPE_DRIFT')
    p=b.plan
    c=p['prospective_caps']
    required=dict(period=p['period'],decision_at=p['decision_at'],natives=len(p['targets']),sources=len(p['sources']),
        expected_keys=p['expected_keys'],independent_keys=144,prepared_objects=p['prepared_reads']['max_files'],
        prepared_bytes=p['prepared_reads']['full_prepared_file_bytes'],rss_cap=c['rss_bytes'],threads=c['threads'],
        output_cap=c['output_bytes'],control_cap=c['control_bytes'],reserve_bytes=c['disk_reserve_bytes'],
        original_source_reads=False,effects=False)
    need(all(r[k]==v for k,v in required.items()) and c['control_bytes']==CONTROL_CAP,'D97_RELEASE_LIMITS')
    plan_keys=b.bucket.keys_for(p,p['targets'])
    need(len(plan_keys)==20720 and len(b.bucket.layout(p))==64 and
         b.bucket.key_digest(plan_keys)==plan['expected_keys_sha256'],'D97_FROZEN_FULL_POOL_KEYS')
    pins=[p['reference_snapshot'],*(x for y in p['prepared_reads']['parts'] for x in y['files'].values())]
    audit.prepared={Path(x['path']) for x in pins}
    need(len(pins)==len(audit.prepared)==709 and sum(x['bytes'] for x in pins)==350760923,'D97_EXACT_PREPARED_SET')
    sp=r['sample']
    need(Path(sp['path']).parent==CTL,'D97_SAMPLE_PATH')
    s=json.loads(bound(sp))
    readiness=r['independent_expectations_readiness']
    need(Path(readiness['path'])==audit.ready and readiness['bytes']<65536,'D97_READINESS_METADATA_ONLY')
    ready=json.loads(bound(readiness))
    need(ready['status']=='EXPECTED_READY' and ready['actual_keys']==s['required_keys']==144 and
         set(s['sources'])==set(p['sources']) and ready['source_count']==8 and
         s['period']==ready['period']==p['period'] and s['signal_at']==ready['signal_at']==p['decision_at'] and
         len(set(s['native_ids']))==ready['case_count']==18 and ready['prespecification']==sp and
         {f'SHARADAR:{n}' for n in s['native_ids']}<=set(p['targets']) and
         not set(ready)&{'rows','raw_values','expected_values','feature_values','records'},'D97_FIXED_SAMPLE_ONLY')
    return SimpleNamespace(loader=loader,b=b,plan=plan,release=release,meta=r,pins=pins,audit=audit)


def preflight(x,sha):
    mdesc,m=file_obj(H/'execution_code_manifest.json')
    need(mdesc['sha256']==sha and m['release']==x.release,'D97_FROZEN_WRAPPER_MANIFEST')
    for n,pin in m['members'].items():
        need(Path(pin['path'])==H/n,'D97_OWN_WRAPPER_PATH')
        bound(pin)
    need(m['artificial_exit']==0,'D97_ARTIFICIAL_PREFLIGHT_HAS_NO_SUCCESS')
    return mdesc


def run(x,manifest):
    b=x.b
    d92=b.d92
    p=x.plan
    out=H/'real_run_v1'
    caps=p['prospective_caps']
    need(not out.exists() and shutil.disk_usage(H).free>=caps['disk_reserve_bytes']+caps['output_bytes'],
         'D97_EXCLUSIVE_RUN_OR_RESERVE')
    pa.set_cpu_count(caps['threads'])
    pa.set_io_thread_count(caps['threads'])
    out.mkdir()
    started=time.monotonic()
    budget=b.bucket.Budget(out,caps,d92)
    with (out/'read_ledger.jsonl').open('xb') as log:
        def note(event):
            log.write(d92.jsonline(event))
            log.flush()
        note(dict(event='D97_REAL_START',pid=os.getpid(),release=x.release,code_manifest=manifest,
            independent_readiness=x.meta['independent_expectations_readiness'],prepared_reads_before=0))
        print('D97_REAL_START',os.getpid(),flush=True)
        reader=d92.PreparedReader(x.pins,note,x.meta['prepared_bytes'])
        try:
            stack=x.loader.adapt_stack(b,p)
            data=b.ns['load_pool'](p,reader,stack,'REAL',caps['rss_bytes'])
            need(len(reader.seen)==len(x.pins)==709 and reader.bytes==350760923,'D97_EXACT_READ_COUNT')
            d92.write_json(out/'premath.json',dict(status='D97_NATIVE_PROVIDER_LOADED',counts=data.counts,
                expected_keys=p['expected_keys'],decision_at=p['decision_at'],financial_catalog_completed=False,
                prepared_count=len(reader.seen),prepared_bytes=reader.bytes,provider_index_persisted=False))
            note(dict(event='D97_PREMATH_COMMITTED',prepared_reads=len(reader.seen)))
            def progress(event):
                note(event)
                if event['event']=='BUCKET_COMMITTED':
                    print('D97_BUCKET_COMMITTED',event['bucket'],event['keys'],flush=True)
            commits,states,key_sha=b.bucket.execute_buckets(out,p,data,stack,d92,'REAL',progress,budget,
                calculation=partial(x.loader.calculate_mixed,d92=d92))
            need(len(commits)==64 and key_sha==p['expected_keys_sha256'],'D97_FINAL_KEYS')
            need(x.audit.readiness_opens==1,'D97_READINESS_ONCE')
            d92.write_json(out/'result.json',dict(status='D97_FULL_MIXED8_READY_FOR_INDEPENDENT_COMPARISON',
                keys=p['expected_keys'],states=states,key_digest=key_sha,bucket_commits=commits,rss_bytes=d92.rss(),
                prepared_objects=len(reader.seen),prepared_bytes=reader.bytes,original_source_reads=0,
                labels_effects=0,arithmetic_acceptance=False,independent_value_reads=0,
                conservative_project_control_bytes=x.audit.control_bytes,control_file_reads=x.audit.control_opens,
                elapsed_seconds=time.monotonic()-started))
            budget.check()
            note(dict(event='D97_COMPLETE'))
        except BaseException as exc:
            note(dict(event='D97_FAILURE_RETAINED',error=repr(exc),prepared_started=len(reader.seen),
                      prepared_returned_bytes=reader.bytes,no_auto_retry=True))
            raise


def main():
    a=argparse.ArgumentParser(description=__doc__)
    a.add_argument('--release',type=Path,required=True)
    a.add_argument('--release-sha256',required=True)
    a.add_argument('--code-manifest-sha256')
    a.add_argument('--execute',action='store_true')
    args=a.parse_args()
    x=authorize(args.release,args.release_sha256)
    if args.execute:
        need(args.code_manifest_sha256,'D97_EXPLICIT_FROZEN_WRAPPER_SHA')
        run(x,preflight(x,args.code_manifest_sha256))
    else:
        print('D97_CONTROL_SCOPE',os.getpid(),len(x.pins),x.plan['expected_keys'],
              x.audit.control_bytes,flush=True)


if __name__=='__main__':
    main()
