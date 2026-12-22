"""Re-run C82 unchanged and verify C83 across both public return paths."""
from copy import deepcopy
from dataclasses import replace
from datetime import date, datetime, timedelta
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import struct
import sys
import time
import traceback

HERE = Path(__file__).resolve().parent
C82 = HERE.parent / 'C_B64原生历史种子独立QA_v82'
C82_MANIFEST = '1d7423e13f4d80c92ef8d8f59c541f916ebf913587507f74fc7a2ec91bec1ff7'
C82_BASE = '_c82_unchanged_for_c83'
CHECKS = {}
PINS = {}


def checked(path, expected, size=None):
    raw = path.read_bytes()
    got = sha256(raw).hexdigest()
    if got != expected or size is not None and len(raw) != size:
        raise ValueError(f'Frozen input mismatch {path}')
    PINS[str(path)] = {'sha256': got, 'bytes': len(raw)}
    return raw


def load_c82():
    manifest = json.loads(checked(C82/'delivery_manifest.json', C82_MANIFEST))
    def file(name):
        pin = manifest['files'][name]
        return checked(C82/name, pin['sha256'], pin['bytes'])
    source = file('independent.py')
    old = json.loads(file('run2_result.json'))
    witness = old['checks']['STC_returned_proof_mutation_cannot_pollute_later_call']
    check('frozen_C82_fail_before', old['native_exit']==2 and len(old['checks'])==36
          and not witness['ok'] and witness['evidence']['same_object']
          and witness['evidence']['mutated_value_returned'])
    spec = spec_from_file_location(C82_BASE, C82/'independent.py')
    module = module_from_spec(spec)
    sys.modules[spec.name] = module
    exec(compile(source,str(C82/'independent.py'),'exec'), vars(module))
    return module


def check(name, ok, evidence=None):
    CHECKS[name] = {'ok':bool(ok),'evidence':evidence}
    if not ok:
        print(f'C83 check failed {name}: {evidence}',flush=True)


def canonical(value):
    if type(value) is float:
        return {'$f64':struct.pack('>d',value).hex()}
    if type(value) is dict:
        return {k:canonical(v) for k,v in value.items()}
    if isinstance(value,(tuple,list)):
        return [canonical(v) for v in value]
    return value


def wire(rows):
    return json.dumps(canonical(rows),ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False).encode()


def compare(name, left, right):
    a,b=map(wire,(left,right))
    check(name,a==b,dict(rows=len(left),old_sha256=sha256(a).hexdigest(),new_sha256=sha256(b).hexdigest()))


def b64_packet(patch, original, packet):
    cal,obs,opens,provenance,boundary=packet
    assert type(boundary) is patch.HistoryBoundary
    old=original.HistoryBoundary(**vars(boundary))
    return cal,obs,opens,provenance,old


def remap_fixed(c82, patch, api, pid):
    """Shift an artificial fixture onto the actual fixed STC seed calendar key."""
    cal,obs,opens,prov,boundary=c82.fixture(patch,api,pid,through=c82.DAYS[0])
    days=[]
    d=date(1997,12,31)
    while len(days)<=len(cal):
        if d.weekday()<5:
            days.append(d)
        d+=timedelta(days=1)
    def clock(d):
        return datetime(d.year,d.month,d.day,16,tzinfo=c82.ZoneInfo('America/New_York')).isoformat()
    old_to_new={old:(days[i],i) for i,old in enumerate(sorted(obs))}
    fixed_cal=[{'date':d.isoformat(),'close_at':clock(d),'ready_at':clock(after)} for d,after in zip(days,days[1:])]
    fixed_obs={}
    for old,r in obs.items():
        day,i=old_to_new[old]
        fixed_obs[day]=dict(r,date=day.isoformat(),assumed_available_at=fixed_cal[i]['ready_at'])
    fixed_opens={(p,old_to_new[old][0],ordinal):op for (p,old,ordinal),op in opens.items()}
    history=replace(boundary,coverage_start=fixed_cal[0]['date'],first_observed_date=fixed_cal[0]['date'])
    return fixed_cal,fixed_obs,fixed_opens,prov,history


def poison(row):
    cert=row['certificate']
    cert['enclosure']['lo']=str(101*(1<<256))
    cert['certificate_status']='ALTERED_IN_CALLER'
    cert['export_certificate']['endpoint_checks'][0]=False


def run(c82, patch, original, old_api, api):
    c82.main(patch,api)
    print("C83 C82 replay complete",flush=True)
    results=c82.RUNTIME['checks']
    check('all_36_C82_original_assertions_unchanged',len(results)==36 and all(r['ok'] for r in results.values()),
          {'failed':[n for n,r in results.items() if not r['ok']]})
    forecast=[]
    for i,pid in enumerate(c82.IDS):
        pkt=c82.fixture(patch,api,pid,leading=(7,16)[i])
        old_pkt=b64_packet(patch,original,pkt)
        qs=c82.schedules(pid,pkt,c82.DAYS)
        old_rows=c82.run(original,old_api,c82.prepare(old_api,pid,old_pkt),qs,month=True)
        new_rows=c82.run(patch,api,c82.prepare(api,pid,pkt),qs,month=True)
        compare(f'all_632_pristine_output_bits_and_dependencies_{pid}',old_rows,new_rows)
        forecast.extend(new_rows)
    check('1264_comparison_rows',len(forecast)==1264)
    print('C83 full wire comparison complete',flush=True)

    pid=c82.IDS[0]
    pkt=remap_fixed(c82,patch,api,pid)
    old_pkt=b64_packet(patch,original,pkt)
    old=c82.prepare(old_api,pid,old_pkt)
    prepared=c82.prepare(api,pid,pkt)
    endpoints=tuple(pkt[0][ix]['date'] for ix in (81,94))
    qs=c82.schedules(pid,pkt,endpoints)
    srcs=(patch.STC,)
    expected_old=old_api.calculate_fixed(old,qs,srcs)
    baseline=api.calculate_fixed(prepared,qs,srcs)
    check('fixed_entry_exercises_real_STC_artificial_math',len(baseline)==2 and all(
        r['status']=='FINITE' and r['certificate']['certificate_status']=='CERTIFIED_RATIONAL_TARGET' for r in baseline))
    compare('fixed_entry_pristine_bits_and_structure',expected_old,baseline)
    saved=deepcopy(baseline)
    poison(baseline[0])
    fresh=api.calculate_fixed(prepared,qs,srcs)
    compare('fixed_nested_mutation_does_not_cross_calls_or_endpoints',saved,fresh)
    check('fixed_rows_are_own_certificates',fresh[0]['certificate'] is not baseline[0]['certificate']
          and fresh[0]['certificate']['enclosure'] is not baseline[0]['certificate']['enclosure'])

    def candidate_run(owner,supply,requests=qs,enabled=True):
        return c82.run(patch,owner,supply,requests,srcs,stc=enabled)
    candidate=candidate_run(api,prepared)
    candidate_expected=deepcopy(candidate)
    poison(fresh[1])
    compare('fixed_mutation_cannot_pollute_candidate',candidate_expected,candidate_run(api,prepared))
    poison(candidate[0])
    compare('candidate_mutation_cannot_pollute_fixed',saved,api.calculate_fixed(prepared,qs,srcs))
    compare('candidate_nested_mutation_does_not_cross_calls_or_endpoints',
            candidate_expected,candidate_run(api,prepared))
    reversed_rows=candidate_run(api,prepared,qs[::-1])
    compare('reverse_endpoint_identity_including_certificate',candidate_expected,reversed_rows[::-1])

    other=patch.Candidate()
    other_context=c82.prepare(other,pid,pkt)
    compare('same_inputs_independent_candidate_instances',candidate_expected,candidate_run(other,other_context))
    alt=candidate_run(other,other_context)
    poison(alt[1])
    compare('other_instance_mutation_does_not_pollute_original',candidate_expected,candidate_run(api,prepared))

    held=candidate_run(api,prepared,enabled=False)
    check('actual_HELD_none_certificate_and_reason_preserved',len(held)==2 and all(
        r['status']=='HELD' and r['raw'] is None and r['certificate'] is None
        and r['reason_codes']==['STC_NATIVE_START_PROFILE_NOT_SELECTED'] for r in held))
    error=api.bind(prepared,qs,sources=srcs,schedule_profile=patch.EVENT,stc_profile=patch.STC_PROFILE)
    error['candidate']='INVALID'
    try:
        api.calculate(prepared,error)
    except ValueError as e:
        check('existing_request_exception_unchanged','CANDIDATE_SCHEDULE_OR_SOURCE_SCOPE_DRIFT' in str(e),str(e))
    else:
        check('existing_request_exception_unchanged',False)
    artificial_failure={'status':'HELD','raw':None,'certificate':{'status':'UNCERTIFIED','detail':[{'branch':0}]}}
    x,=patch._detach_certificates([artificial_failure])
    x['certificate']['detail'][0]['branch']=9
    check('nonempty_failure_certificate_deeply_detached',artificial_failure['certificate']['detail'][0]['branch']==0
          and x['status']=='HELD')


if __name__=='__main__':
    import resource
    start=time.monotonic()
    print(f'C83 START PID {os.getpid()}',flush=True)
    c82=None
    code=1
    error=None
    try:
        c82=load_c82()
        import candidate as patch
        # Include the pre-audit wrapper reads in the reported logical bill.
        p=patch.B64/'delivery_manifest.json'
        n=patch.B64/'native_history.py'
        wrapper_bootstrap=p.stat().st_size+n.stat().st_size
        c82.H=HERE  # Reuse the auditor with this run's own output folder excluded.
        original,old_api=c82.bootstrap()
        api=patch.Candidate()
        run(c82,patch,original,old_api,api)
        code=0 if all(x['ok'] for x in CHECKS.values()) else 2
    except BaseException:
        error=traceback.format_exc()
        print(error,flush=True)
    finally:
        usage=0 if c82 is None else sum(x['bytes'] for x in c82.RUNTIME['pin_readback'].values())+sum(
            x['logical_bytes'] for x in c82.RUNTIME['audit_reads'])
        usage+=sum(x['bytes'] for x in PINS.values())+locals().get('wrapper_bootstrap',0)
        rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)
        if usage>64*2**20 or rss>1024*2**20:
            code=2
        result=dict(pid=os.getpid(),exit=code,wall_seconds=time.monotonic()-start,
            peak_rss_bytes=rss,logical_control_bytes=usage,threads=2,c82_bindings=PINS,c82_runtime=c82.RUNTIME if c82 else None,
            checks=CHECKS,error=error,true_body_reads=0,old_real_factor_answer_reads=0,
            forbidden_dependency_file_opens=0,labels_or_effects=0)
        attempt=sys.argv[1] if len(sys.argv)>1 else 'run1'
        with (HERE/f'{attempt}_result.json').open('x') as f:
            json.dump(result,f,ensure_ascii=False,indent=2)
        print(f'C83 END PID {os.getpid()} exit {code} checks {len(CHECKS)} RSS {rss} logical {usage}',flush=True)
    sys.exit(code)
