"""Re-run C70 public fixtures on frozen B56; no vendor or prior result bodies."""
from collections import Counter
from datetime import date
from difflib import unified_diff
from hashlib import sha256
from importlib import util
import json
import os
from pathlib import Path
import resource
import sys
from time import monotonic
import traceback
from types import FunctionType, SimpleNamespace

import pyarrow as pa

HERE=Path(__file__).resolve().parent
NUM=HERE.parent
PROJECT=NUM.parents[1]
B54=NUM/'B_PRICE265原生供给与open读集_v54'
B56=NUM/'B_PRICE265真实拼接修复_v56'
C70=NUM/'C_B54价格原生供给独立验收_v70'
PINS={B54:'a161bc3c54270aeab1007123e9e8725591d4d61262c038567d4a6b44b563bddb',
      B56:'731244de182473bbfaf91db3838b515fd603ab4bbecba75dc9f1779cda34d46d',
      C70:'1efe23e408e3088aef5765f3fd912a7e9cf90ddae9761c7aa881719237d1ca93'}
CHECKS, DETAILS={},{}
BOOT_READS=[]
reference=None
READ_PHASE='bootstrap'


def mark(name,condition,evidence=None):
    CHECKS[name]=dict(ok=bool(condition),evidence=evidence)


def bound(path,sha,size=None):
    data=path.read_bytes()
    assert (size is None or size==len(data)) and sha256(data).hexdigest()==sha,path
    if READ_PHASE=='bootstrap':
        BOOT_READS.append(dict(path=str(path),bytes=len(data),event='open'))
    return data


def member(folder,name,manifest):
    p=manifest[name]
    return bound(folder/name,p['sha256'],p['bytes'])


def compile_module(path,data,name):
    spec=util.spec_from_file_location(name,path)
    m=util.module_from_spec(spec)
    sys.modules[name]=m
    exec(compile(data,str(path),'exec'),vars(m))
    return m


def boot():
    global reference,READ_PHASE
    files={folder:{r['relative_path']:r for r in json.loads(bound(folder/'delivery_manifest.json',sha))['files']}
           for folder,sha in PINS.items()}
    def stat(folder,n):
        return len(files[folder])==n and all((folder/k).stat().st_size==r['bytes'] for k,r in files[folder].items())
    mark('frozen_manifests_count_path_and_size',stat(B54,11) and stat(B56,8) and stat(C70,7))
    src=member(C70,'verify.py',files[C70])
    reference=compile_module(C70/'verify.py',src,'c71_c70_original')
    reference.mark('frozen_B54_11_members_stat',stat(B54,11))
    old=member(B54,'price_native.py',files[B54])
    new=member(B56,'price_native.py',files[B56])
    plan=member(B54,'open_projection_plan.json',files[B54])
    diff=member(B56,'patch.diff',files[B56])
    actual=''.join(unified_diff(old.decode().splitlines(keepends=True),new.decode().splitlines(keepends=True),
                        fromfile='B54/price_native.py',tofile='B56/price_native.py')).encode()
    mark('exact_recomputed_diff_matches_B56',diff==actual)
    DETAILS['bindings']={k:sha256(data).hexdigest() for k,data in zip(('B54','B56','plan','C70'),(old,new,plan,src))}
    reference.ALLOWED.add(B56/'price_native.py')

    def audit(event,args):
        if event=='open' and isinstance(args[0],(str,bytes,os.PathLike)) and Path(os.fsdecode(args[0])).resolve().is_relative_to(HERE):
            return
        reference.audit(event,args)
    READ_PHASE='runtime'
    sys.addaudithook(audit)
    before=compile_module(B54/'price_native.py',old,'c71_b54_frozen')
    after=compile_module(B56/'price_native.py',new,'c71_b56_frozen')
    return before,after,json.loads(plan),sha256(plan).hexdigest()


def scope_join(m,plan,plan_hash):
    # Only the expected private B52 controls are supplied by this fixture.
    # The production join and original plan execute unchanged.
    bounds={int(k):tuple(map(date.fromisoformat,v)) for k,v in plan['source_input_ranges'].items()}
    outer=max(b for _,b in bounds.values())
    shorter=sorted(((hi,pid,lo) for pid,(lo,hi) in bounds.items() if hi<outer))
    head=shorter[0]
    a=next(x for x in reversed(shorter) if x[0]!=head[0])
    members=[head,a]
    groups={}
    lookup={}
    for i,(hi,pid,lo) in enumerate(members):
        first,last,future=(401*i+j+101 for j in range(3))
        groups[pid]={lo:dict(locator=f'C71:synthetic:1:{i}:{first}'),
                     hi:dict(locator=f'C71:synthetic:2:{i}:{last}'),
                     outer:dict(locator=f'C71:synthetic:3:{i}:{future}')}
        lookup[pid,lo,first]=55.+i
        lookup[pid,hi,last]=None if i==0 else 63.25
    distinct_dates=sorted({d for g in groups.values() for d in g})
    sessions=[dict(date=d.isoformat(),close_at=reference.clock(d),input_ready_at=reference.clock(d))
              for d in distinct_dates]
    wire={str(i):{d.isoformat():r for d,r in rows.items()} for i,rows in groups.items()}
    fingerprint=sha256(json.dumps(wire,sort_keys=True).encode()).hexdigest()
    manifest=dict(scope='C71_ARTIFICIAL_ONLY_EXPECTED_CONTROL',native_count=len(members))
    expected=dict(manifest=manifest,prepared_fingerprint=fingerprint)
    supply=SimpleNamespace(describe=lambda:manifest,fingerprint=lambda:fingerprint,_parts=(sessions,{},groups))
    fixture_pin={'test_only':True}
    def control_manifest(path,digest):
        assert path==m.B52 and digest==m.B52_SHA
        return {'prepared_binding.json':fixture_pin}
    def control_data(p,pin):
        assert p==m.B52/'prepared_binding.json' and pin==fixture_pin
        return json.dumps(expected).encode()
    join=FunctionType(m.accepted_real_parts.__code__,dict(vars(m),mf=control_manifest,read_pin=control_data))
    schema=pa.schema(list(m.OPEN_SCHEMA.items()))
    raw=reference.narrow(m,lookup)
    out=pa.concat_tables([raw.slice(0,2),raw.slice(2,2)])
    sink=pa.BufferOutputStream()
    with pa.ipc.new_stream(sink,schema) as writer:writer.write_table(raw)
    ipc_sha=sha256(memoryview(sink.getvalue())).hexdigest()
    token='2d'*16
    receipt=dict(state='EXHAUSTED_SUCCESS',open_plan_sha256=plan_hash,origin=m.REAL,projection_run_id=token,
        b51_projection_run_id='6b9fcf3a7a1c49dd83be12172ccff099',projection_rows=4,open_content_sha256=ipc_sha)
    branch=SimpleNamespace(origin=m.REAL)
    calendar,obs,opens,prov=join(branch,supply,out,receipt,current_projection_run_id=token)
    rows_exact=all(set(obs[pid])=={lo,hi} and all(obs[pid][k]==groups[pid][k] for k in (lo,hi)) for hi,pid,lo in members)
    mark('B56_join_returns_exact_TWO_distinct_native_prefixes_and_full_future_calendar',
         len(opens)==4 and opens==lookup and rows_exact and calendar[-1]['date']==outer.isoformat()
         and [x['date'] for x in calendar]==[d.isoformat() for d in distinct_dates]
         and set(obs)==set(bounds) and sum(len(v) for v in obs.values())==4,
         {'input_lookalike_observed':6,'exact_narrow_rows':4,'full_calendar_through':outer.isoformat(),
          'native_endpoint_dates':{str(pid):hi.isoformat() for hi,pid,_ in members},
          'returned_rows':sum(len(v) for v in obs.values())})
    mark('B56_output_binding_retains_both_fingerprints_and_arrow_NULL',
         prov['origin']==m.REAL and prov['base_supply_sha']==fingerprint and prov['open_projection_sha']==ipc_sha
         and sum(v is None for v in opens.values())==1,
         {'base_sha256':fingerprint,'open_arrow_sha256':ipc_sha,'arrow_nulls':sum(v is None for v in opens.values())})

    def reject(name,fn,token):
        try:fn()
        except ValueError as exc:mark(name,token in str(exc),str(exc))
        else:mark(name,False,'accepted')

    bad=out.set_column(3,'open',out['open'].cast(pa.float32()))
    reject('join_rejects_wrong_arrow_width_even_with_valid_receipt_header',
           lambda:join(branch,supply,bad,receipt,current_projection_run_id=token),'EXACT_NARROW_OPEN_SCHEMA')
    reject('join_rejects_artificial_completion_origin_in_real_only_branch',
           lambda:join(branch,supply,out,dict(receipt,origin=m.FIXTURE),current_projection_run_id=token),
           'OPEN_RECEIPT_EXACT_FRESH_SCOPE')


def run():
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    before,after,plan,plan_sha=boot()
    reference.join_fixture(after,plan,plan_sha)
    scope_join(after,plan,plan_sha)
    register=lambda pins:reference.ALLOWED.update(pins)
    api=after.NativeAPI(after.FIXTURE,on_public_pins=register)
    reference.plan_review(after,plan,api)
    all_new=reference.native_calls(after,api)
    mark('frozen_C70_suite_46_assertions_now_all_pass',len(reference.CHECKS)==46 and
         all(x['ok'] for x in reference.CHECKS.values()),
         {'failures':[k for k,x in reference.CHECKS.items() if not x['ok']]})

    old_api=before.NativeAPI(before.FIXTURE,on_public_pins=register)
    pid=901131
    cal,obs,opens=reference.fixture(before,pid)
    table=reference.narrow(before,opens)
    bound=old_api.prepare(pid,cal,obs,before.open_index(table,{pid}),
                          provenance=reference.prov(before,before.open_content_sha(table)))
    all_old=old_api.calculate(bound,reference.scope(pid,cal,reference.EARLY,reference.LATE))
    old_by=reference.keyed(all_old)
    new_by=reference.keyed(all_new)
    delta=[{f for f in old_by[k].keys()|new_by[k].keys() if old_by[k].get(f)!=new_by[k].get(f)}
           for k in old_by.keys()&new_by.keys()]
    mark('all_632_native_results_identical_to_B54_except_execution_version',
         len(old_by)==len(new_by)==632 and old_by.keys()==new_by.keys() and
         all(s=={'execution_version'} for s in delta) and
         all(row['execution_version']==after.VERSION for row in all_new),
         {'normalization':['execution_version'],'comparison_rows':len(delta)})

    d=date.fromisoformat(reference.LATE)
    obs[d]['actual_available_at']=next(c['ready_at'] for c in cal if c['date']==reference.LATE)
    try:api.prepare(pid,cal,obs,opens,provenance=reference.prov(after))
    except ValueError as exc:mark('actual_availability_stays_NULL_REQUIRED_BY_native_ingress',
                                 'EXACT_NATIVE_ROW_AND_ACTUAL_NULL' in str(exc),str(exc))
    else:mark('actual_availability_stays_NULL_REQUIRED_BY_native_ingress',False,'accepted')
    DETAILS.update(keys=len(all_new),states=dict(Counter(row['status'] for row in all_new)),
                   real_values_read=0,old_answers_read=0,labels=0,effect_tests=0,planned_REAL_outputs=5056)
    return all_new


def save(name,data):
    with (HERE/(os.environ.get('C71_ATTEMPT','')+name)).open('x') as f:
        json.dump(data,f,indent=2,ensure_ascii=False,default=str,allow_nan=False)


if __name__=='__main__':
    start=monotonic()
    print(json.dumps({'stage':'START','pid':os.getpid()}),flush=True)
    try:save('artificial_rows.json',run())
    except Exception:DETAILS['exception']=traceback.format_exc()
    resource_use=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)
    failures=[k for k,r in CHECKS.items() if not r['ok']]
    ledger=BOOT_READS+(reference.READS if reference else [])
    read_bytes=sum(r['bytes'] for r in ledger)
    status=2 if failures or 'exception' in DETAILS or resource_use>2**30 or read_bytes>64*2**20 else 0
    result=dict(status='ISSUES' if status else 'PASS_LIMITED_C71_ARTIFICIAL',
       pid=os.getpid(),exit=status,checks=len(CHECKS),reused_checks=len(reference.CHECKS) if reference else 0,
       failures=failures,control_bytes=read_bytes,wall_s=monotonic()-start,peak_rss_bytes=resource_use,details=DETAILS)
    save('result.json',result)
    save('checks.json',CHECKS)
    save('reused_C70_checks.json',reference.CHECKS if reference else {})
    save('read_ledger.json',ledger)
    print(json.dumps(result,ensure_ascii=False),flush=True)
    sys.exit(status)
