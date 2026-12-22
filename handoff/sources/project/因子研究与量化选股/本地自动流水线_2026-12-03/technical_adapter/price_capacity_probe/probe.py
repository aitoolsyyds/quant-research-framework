"""Measure a three-endpoint PRICE265 acceptance slice, with no change to result wire."""
import argparse
from collections import Counter
from functools import wraps
from hashlib import sha256
import json
import os
from pathlib import Path
import resource
import sys
from time import perf_counter, process_time
from types import FunctionType

HERE=Path(__file__).resolve().parent
REV=HERE.parent/'price_production_adopted_stc'
EXPECTED_MANIFEST='596ef11e10c64329898ef647a04bd344c449ae1896c58e7806c40c27c52b62ca'
NATIVE=122988
DAYS=['2010-01-04','2010-07-06','2010-12-31']
RUN=HERE/'real_2010_44_capacity_v1'
PLAN=HERE/'probe_plan.json'


def boot():
    def content(path):
        return sha256(path.read_bytes()).hexdigest()
    manifest=REV/'delivery_manifest.json'
    if content(manifest)!=EXPECTED_MANIFEST:
        raise ValueError('FROZEN_STC_REVISION')
    for ref in json.loads(manifest.read_bytes())['files']:
        if ref['path'] in ('boundary.py','registration.py','readback.py'):
            if content(REV/ref['path'])!=ref['sha256']:
                raise ValueError('FROZEN_STC_REVISION_MEMBER')
    sys.path.insert(0,str(REV))
    import boundary, registration, readback
    return boundary,registration,readback


BOUNDARY,REG,CHECK=boot()
require=BOUNDARY.require
wire=BOUNDARY.wire
digest=BOUNDARY.digest


def measure(stage, function, sink, fields=lambda args:{}, after=lambda result:{}):
    @wraps(function)
    def wrapper(*args,**kwargs):
        start,cpu=perf_counter(),process_time()
        result=None
        returned=False
        try:
            result=function(*args,**kwargs)
            returned=True
            return result
        finally:
            sink(dict(stage=stage, wall_seconds=perf_counter()-start, process_cpu_seconds=process_time()-cpu,
                      peak_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*
                                     (1 if sys.platform=='darwin' else 1024),
                      returned=returned,**fields(args),**(after(result) if returned else {})))
    return wrapper


def instrumented_calculate(req,out,*,appointments,targets,sink):
    origin=BOUNDARY.producer

    def timed_base():
        base=origin.frozen_base()
        original_runtime=base.runtime
        old_frames=base.Frames

        class Frames(old_frames):
            def native(self,*args,**kwargs):
                return measure('verified_native_frames',super().native,sink,
                               after=lambda x:{'rows':len(x)})(*args,**kwargs)

        def runtime(m):
            batch,codec,rt,frame=original_runtime(m)
            batch.NativePrefix.rows=measure('finite_calculation',batch.NativePrefix.rows,sink,
                                            fields=lambda a:{'endpoints':a[2]})
            codec.encode=measure('canonicalize_and_encode_arrow',codec.encode,sink,
                                 after=lambda r:{'arrow_bytes':{k:v.nbytes for k,v in r[0].items()}})
            codec.write_parquet=measure('parquet_write',codec.write_parquet,sink,
                                        fields=lambda a:{'table':a[0].name,'partition':a[0].parent.name},
                                        after=lambda r:{'bytes':r['bytes']})
            codec.verify_payload=measure('published_wire_roundtrip',codec.verify_payload,sink)
            return batch,codec,rt,frame
        base.runtime=runtime
        base.Frames=Frames
        return base

    def timed_dispatch(base):
        core=origin.recursive_dispatch(base)
        def certificate_size(rows):
            return sum(len(wire(r['certificate'])) for r in rows if r.get('certificate') is not None)

        def record_certificate_size(rows):
            measured=measure('certificate_json_serialize',certificate_size,sink,
                             after=lambda n:{'serialized_bytes':n})
            measured(rows)
            return {}

        return measure('recursive_calculation',core,sink,
                       fields=lambda a:{'endpoints':[d['observation_session'] for d in a[6]]},
                       after=record_certificate_size)

    original=origin.calculate
    runner=FunctionType(original.__code__,dict(original.__globals__,frozen_base=timed_base,
                                                recursive_dispatch=timed_dispatch),original.__name__)
    return measure('total_producer',runner,sink)(req,out,appointments=appointments,targets=targets)


def binding():
    base,req,spec,pins=REG.build()
    oracle_pin,oracle=REG.control(base,REG.SAMPLE/'EXPECTED_READY.json',REG.EXPECTED_SHA)
    rows,stc_pins,checker=REG.bind_stc(base,pins['prespecified'],oracle_pin,oracle,execute_checker=True)
    targets={str(NATIVE):DAYS}
    require(all(d in spec['targets'][str(NATIVE)] for d in DAYS),'ADOPTED_OUTPUT_SUBSET')
    nplan=base.obj(req['native_index'])
    frames=[f for f in nplan['observations'][str(NATIVE)]['windows'] if f['day_start']<=DAYS[-1]]
    paths={f['path'] for f in frames}
    parts=[p for p in req['parts'] if p['path'] in paths]
    require({p['path'] for p in parts}==paths and len(parts)==10
            and sum(p['bytes'] for p in parts)==45300050,'EXACT_10_PREPARED_READS')
    def selected(rows):
        return [r for r in rows if r['key'][1]==f'SHARADAR:{NATIVE}' and r['key'][0] in DAYS]
    regular,stc=selected(oracle['expected_rows']),selected(rows)
    require(len(regular)==9 and len(stc)==3,'PRESPECIFIED_12_EXISTING_SAMPLE_KEYS')
    probe=req | dict(target_sha256=digest(targets),component_keys=948,endpoint_block=1,parts=parts,
                     prepared_encoded_cap=45300050,task_id='price265-bucket44-capacity-probe')
    subset=spec | dict(targets=targets, appointments={d:spec['appointments'][d] for d in DAYS},
                       true_no_history_pairs=[],component_key_sha256=None)
    report=dict(status='DISABLED_UNTIL_CONTROLLER_RELEASE',family='PRICE265',year='2010',bucket=44,
                native=NATIVE,days=DAYS,probe_components=948,full_bucket_components=req['component_keys'],
                target_sha256=probe['target_sha256'],scope=pins,independent_expected=oracle_pin,
                stc=stc_pins,ordered_dependencies=oracle['ordered_dependencies'],
                prepared_parts=parts,prepared_bytes=45300050,frames=frames,output=str(RUN),
                limits=dict(output_bytes=req['output_cap'],rss_bytes=req['rss_cap'],threads=2,
                            free_reserve=req['disk_reserve']),formula_calls_in_plan=0,quote_open_in_plan=0,
                measurement=['finite and recursive CPU/wall per endpoint','Arrow encoder CPU/wall and in-memory table bytes',
                             'Parquet per-table bytes and CPU/wall','complete wire verification CPU/wall',
                             'stage process peak RSS high-water mark','independent B 12-sample readback'])
    return base,probe,subset,oracle | dict(expected_rows=regular),oracle_pin,stc,checker,report


def real_run(release,digest_arg):
    base,req,spec,oracle,oracle_pin,stc,checker,plan=binding()
    ctl=REG.PROJECT/'中控/新中控接手_2026-12-01'
    require(release.is_absolute() and release.resolve()==release and release.parent==ctl
            and not RUN.exists(),'CONTROLLED_PROBE_SCOPE_AND_EXCLUSIVE_OUTPUT')
    _,ticket=REG.control(base,release,digest_arg)
    require(ticket==dict(status='APPROVED_PRICE265_BOUNDED_CAPACITY_PROBE',
                         plan=base.pin(PLAN),code=base.pin(HERE/'delivery_manifest.json'),
                         output=str(RUN),effects=False)
            and json.loads(PLAN.read_bytes())==plan,'EXACT_CONTROLLER_PROBE_RELEASE')
    require(all(os.environ.get(k)=='2' for k in ('OMP_NUM_THREADS','OPENBLAS_NUM_THREADS',
                       'MKL_NUM_THREADS','NUMEXPR_NUM_THREADS','VECLIB_MAXIMUM_THREADS')),'EXACT_THREAD_CAP')
    require(req['prepared_encoded_cap']==plan['prepared_bytes'],'EXACT_PREBODY_BYTES')
    import shutil
    require(shutil.disk_usage(HERE).free>=req['disk_reserve']+req['output_cap'],'DISK_RESERVE_BEFORE_MARKET')
    conn=base.consume(oracle['ordered_dependencies'],16<<20)
    keys={tuple(r['key']) for r in [*oracle['expected_rows'],*stc]}
    expected=[r for r in json.loads(conn) if tuple(r['key']) in keys]
    require(len(expected)==len(keys)==12,'EXACT_SUBSET_ORDERED_DEPENDENCIES')
    RUN.mkdir()
    try:
        with (RUN/'metrics.jsonl').open('xb') as stream:
            def sink(event):
                stream.write(wire(event)+b'\n')
                stream.flush()
                total=sum(f.stat().st_size for f in RUN.rglob('*') if f.is_file())
                require(total<=req['output_cap']-8192 and shutil.disk_usage(RUN).free>=req['disk_reserve'],
                        'PROBE_COMBINED_OUTPUT_AND_RESERVE')
            deps=RUN/'expected_ordered_subset.json'
            with deps.open('xb') as f:
                f.write(wire(expected))
            oracle['ordered_dependencies']=base.pin(deps)
            committed=RUN/'computed'
            ready=instrumented_calculate(req,committed,appointments=list(spec['appointments'].values()),
                                          targets={NATIVE:DAYS},sink=sink)
            result=measure('independent_readback',CHECK.check,sink)(
                req,spec,oracle,oracle_pin,committed,stc_rows=stc,stc_pin=plan['stc']['ready'],
                check_stc=checker.check_result_certificate)
        sizes=Counter()
        for f in committed.rglob('*'):
            if f.is_file():
                sizes[f.name]+=f.stat().st_size
        require(sum(f.stat().st_size for f in RUN.rglob('*') if f.is_file())<=req['output_cap']-8192,
                'PROBE_TOTAL_OUTPUT_CAP')
        report=dict(pid=os.getpid(),key_count=ready['expected'],parent_scope_keys=3208032,
                    phases=base.pin(RUN/'metrics.jsonl'),size_by_file=dict(sizes),
                    limited_probe=True,independent_checks=result['observed']['counts'],effects=False)
        with (RUN/'CAPACITY_RESULT.json').open('xb') as f:
            f.write(wire(report)+b'\n')
        print(json.dumps(report),flush=True)
    except BaseException as e:
        with (RUN/'FAILURE.json').open('xb') as f:
            f.write(wire(dict(pid=os.getpid(),error=repr(e),effects=False))+b'\n')
        raise


if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('command',choices=('plan','run'))
    parser.add_argument('--release',type=Path)
    parser.add_argument('--release-sha256')
    args=parser.parse_args()
    if args.command=='plan':
        _,_,_,_,_,_,_,plan=binding()
        with PLAN.open('xb') as f:
            f.write(wire(plan)+b'\n')
        print('planned scope 948 keys, no quote read',flush=True)
    else:
        require(args.release and args.release_sha256,'NO_REAL_PROBE_RELEASE')
        real_run(args.release,args.release_sha256)
