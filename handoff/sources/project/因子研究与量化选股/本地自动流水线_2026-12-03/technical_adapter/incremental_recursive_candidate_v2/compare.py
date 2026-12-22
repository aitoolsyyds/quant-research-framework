"""One reversible comparison with an already-accepted 948-key capacity baseline."""
import argparse
from contextlib import ExitStack
from hashlib import sha256
import json
import os
from pathlib import Path
import shutil
import sys
from types import FunctionType, ModuleType, SimpleNamespace

HERE=Path(__file__).resolve().parent
CAPACITY=HERE.parent/'price_capacity_probe'
INCREMENTAL=HERE
BEFORE=CAPACITY/'real_2010_44_capacity_v1'
AFTER=HERE/'real_matched_compare_v2'
CAPACITY_SHA='1378998d09015a48612af6cbf48876fdfa6ac6fc8880d03ae3360359009a4b08'
CANDIDATE_SHA='afdf0b4716043ac1d49f8247e1f030515b86b4ae31e9b75c14fd7d73f0a2a408'
BASELINE_READY='83b43283992ae6c02ccc1bec257f5ede58ecea71e4615998cffd8ae7ab946c7e'
BASELINE_REPORT='02543d04083c5803dbb0f69e13f6f668d9b8cee8fb090d5588b7eaddd1046369'
BASELINE_METRICS='973186d068f2bac3ec200fb5ef8ccd59f037b20c5586a564aa5af6e183b6c526'
BASELINE_ORDERED='aba01a6a3637c6ae34c60349559a4ee34908de9a114145281cf5d27bdf9beba1'
PLAN=HERE/'matched_plan.json'


def load(path,digest,name):
    raw=path.read_bytes()
    if sha256(raw).hexdigest()!=digest:
        raise ValueError('FROZEN_PROBE_CODE_CHANGED: '+path.name)
    mod=ModuleType(name)
    mod.__file__=str(path)
    sys.modules[name]=mod
    exec(compile(raw,str(path),'exec'),vars(mod))
    return mod


probe=load(CAPACITY/'probe.py',CAPACITY_SHA,'_accepted_price_capacity_probe')
candidate=load(INCREMENTAL/'candidate.py',CANDIDATE_SHA,'_accepted_incremental_algorithm')
base=probe.BOUNDARY.frozen_base()
require=probe.require
wire=probe.wire


def clone(func,**global_changes):
    copied=FunctionType(func.__code__,dict(func.__globals__,**global_changes),
                        func.__name__,func.__defaults__,func.__closure__)
    copied.__kwdefaults__=func.__kwdefaults__
    return copied


def run_candidate(req,out,*,appointments,targets,sink):
    require(req['endpoint_block']==1 and len(targets)==1,'SINGLE_NATIVE_SINGLE_ENDPOINT_PARTITIONS')
    origin=probe.BOUNDARY.producer
    active_api=None
    active_pool=None
    with ExitStack() as stack:
        def recursive_dispatch(local_base):
            run=origin.recursive_dispatch(local_base)
            def reuse_at_endpoint(api,*args,**kwargs):
                nonlocal active_api,active_pool
                scope=candidate.endpoint_scope(api,args[0],args[4],origin.REAL_PROFILE)
                if active_api is None:
                    active_api=api
                    active_pool=stack.enter_context(candidate.using_reuse(api,scope))
                require(api is active_api,'SINGLE_API_TRAJECTORY_CONTEXT')
                active_pool.require_scope(scope)
                return run(api,*args,**kwargs)
            return reuse_at_endpoint

        def latest_first(start,stop,step):
            return reversed(range(start,stop,step))

        # The exact pinned calculate function has one range, the partition loop.
        # Each endpoint independently validates input, computes, and writes.
        compute=clone(origin.calculate,range=latest_first)
        instrumentation_context=SimpleNamespace(producer=SimpleNamespace(
            calculate=compute,recursive_dispatch=recursive_dispatch,frozen_base=origin.frozen_base))
        measured=clone(probe.instrumented_calculate,BOUNDARY=instrumentation_context)
        ready=measured(req,out,appointments=appointments,targets=targets,sink=sink)
        return ready,dict(active_pool.counts)


def parts(ready,out):
    result={}
    for ref in ready['files']:
        path=Path(ref['path'])
        require(path.is_relative_to(out),'OWNED_COMMIT_PATH')
        if path.name!='COMMIT.json':
            continue
        label=path.parent.name
        require(label.startswith('block_') and label not in result,'UNIQUE_DAY_BLOCK')
        cm=base.obj(ref)
        result[label]=dict(keys=cm['keys'],canonical_sha256=cm['canonical'])
    return result


def pinned_control(path,digest):
    return probe.REG.control(base,path,digest)


def binding():
    _,req,spec,oracle,oracle_pin,stc,checker,baseline_plan=probe.binding()
    ready_pin,ready=pinned_control(BEFORE/'computed/READY.json',BASELINE_READY)
    report_pin,report=pinned_control(BEFORE/'CAPACITY_RESULT.json',BASELINE_REPORT)
    metrics=base.pin(BEFORE/'metrics.jsonl')
    ordered=base.pin(BEFORE/'expected_ordered_subset.json')
    require(metrics['sha256']==BASELINE_METRICS and report['phases']==metrics and ordered['sha256']==BASELINE_ORDERED,
            'ACCEPTED_BASELINE_CONTROL_PINS')
    require(ready['expected']==report['key_count']==948 and ready['prepared_once']==req['parts']
            and report['independent_checks']['numeric']==dict(mode='prespecified_sample',checked=12,expected=12,differences=0)
            and ready['target_sha256']==req['target_sha256'] and ready['input_manifest_sha256']==req['input_manifest_sha256'],
            'ACCEPTED_BASELINE_SAME_INPUTS_AND_SCOPE')
    before_parts=parts(ready,BEFORE/'computed')
    require(len(before_parts)==3 and {r['keys'] for r in before_parts.values()}=={316},'BASELINE_THREE_VALID_COMMITS')
    plan=dict(status='DISABLED_UNTIL_CONTROLLER_MATCHED_PROBE_RELEASE',scope=baseline_plan['scope'],
              dates=probe.DAYS,native=probe.NATIVE,component_keys=948,full_bucket_keys=3208032,
              baseline=dict(ready=ready_pin,report=report_pin,metrics=metrics,
                            parts=before_parts,observed=ready['observed'],ordered_subset=ordered),
              prior_expected=oracle_pin,stc=baseline_plan['stc'],prepared_once=req['parts'],
              prepared_encoded_total=45300050,limits=baseline_plan['limits'],
              price_reads_in_plan=0,matching='exact per-day canonical SHA and 12 B independent checks',
              output=str(AFTER),effects=False)
    return req,spec,oracle,oracle_pin,stc,checker,plan


def compare_release(release,checksum):
    req,spec,oracle,oracle_pin,stc,checker,plan=binding()
    require(release.parent==probe.REG.PROJECT/'中控/新中控接手_2026-12-01'
            and not AFTER.exists(),'SINGLE_CONTROLLER_RELEASE_AND_OUTPUT')
    _,authority=pinned_control(release,checksum)
    require(authority==dict(status='APPROVED_PRICE265_SINGLE_MATCHED_INCREMENTAL_PROBE',
                            plan=base.pin(PLAN),code=base.pin(HERE/'delivery_manifest.json'),
                            output=str(AFTER),effects=False)
            and json.loads(PLAN.read_bytes())==plan,'PINNED_MATCHED_RELEASE')
    require(all(os.environ.get(k)=='2' for k in ('OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS',
                                                'NUMEXPR_NUM_THREADS','VECLIB_MAXIMUM_THREADS'))
            and req['prepared_encoded_cap']==45300050
            and shutil.disk_usage(HERE).free>=req['disk_reserve']+req['output_cap'],'RESOURCES_BEFORE_BODY')
    AFTER.mkdir()
    try:
        oracle['ordered_dependencies']=plan['baseline']['ordered_subset']
        compiled=AFTER/'computed'
        with (AFTER/'metrics.jsonl').open('xb') as log:
            def sink(event):
                log.write(wire(event)+b'\n')
                log.flush()
                require(sum(p.stat().st_size for p in AFTER.rglob('*') if p.is_file())<=req['output_cap']-8192
                        and event['peak_rss_bytes']<=req['rss_cap'],'MATCHED_PROBE_OUTPUT_OR_RSS')
            result,reuse=run_candidate(req,compiled,appointments=list(spec['appointments'].values()),
                                       targets={probe.NATIVE:probe.DAYS},sink=sink)
            measured=probe.measure('independent_readback',probe.CHECK.check,sink)(
                req,spec,oracle,oracle_pin,compiled,stc_rows=stc,stc_pin=plan['stc']['ready'],
                check_stc=checker.check_result_certificate)
        now=parts(result,compiled)
        require(now==plan['baseline']['parts'] and result['observed']==plan['baseline']['observed'],
                'FULL_WIRE_OR_STATE_MISMATCH')
        report=dict(pid=os.getpid(),scope=948,canonical_equal=True,counts=measured['observed']['counts'],
                    baseline=plan['baseline'],metrics=base.pin(AFTER/'metrics.jsonl'),reuse=reuse,
                    prepared_read_once=result['prepared_once'],effects=False)
        with (AFTER/'MATCHED_RESULT.json').open('xb') as f:
            f.write(wire(report)+b'\n')
        print(json.dumps(report),flush=True)
    except BaseException as error:
        with (AFTER/'FAILURE.json').open('xb') as f:
            f.write(wire(dict(pid=os.getpid(),error=repr(error),effect_calls=0))+b'\n')
        raise


if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('command',choices=('plan','run'))
    parser.add_argument('--release',type=Path)
    parser.add_argument('--release-sha256')
    args=parser.parse_args()
    if args.command=='plan':
        *_,plan=binding()
        with PLAN.open('xb') as f:
            f.write(wire(plan)+b'\n')
        print('Matched plan created; real quote opens 0.',flush=True)
    else:
        require(args.release and args.release_sha256,'MATCHED_PROBE_STILL_DISABLED')
        compare_release(args.release,args.release_sha256)
