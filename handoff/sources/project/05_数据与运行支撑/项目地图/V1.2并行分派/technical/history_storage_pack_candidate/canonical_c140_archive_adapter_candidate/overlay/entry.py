"""Disabled-by-default bucket-year candidate for the existing scheduler_v2 ledger."""
import argparse
from collections import Counter
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import sys

from annual import HERE,MATCH,PRODUCER,dir_size,expected_grid,run
from compact import Book,need,read_committed

PIPELINE=HERE.parents[1]
PROJECT=PIPELINE.parent
STATE=PIPELINE/'runtime/state'
CTL=PROJECT/'中控/新中控接手_2026-12-01'
CAPACITY_ID='price265_2010_44_native122988_capacity'
FULL_ID='price265_2010_44_annual_full'
PROFILE={'capacity':(CAPACITY_ID,'PRICE265_PROGRAM_VALIDATION',HERE/'capacity_122988_2010',
                     CTL/'PRICE265原生122988完整年度程序验收放行_v1.json'),
         'full':(FULL_ID,'PRICE265',HERE/'full_2010_44',
                 CTL/'PRICE265桶44完整年度程序登记放行_v1.json')}
CAPACITY_NATIVE=122988


def pin(path,raw=None):
    if raw is None:
        raw=path.read_bytes()
    return dict(path=str(path),bytes=len(raw),sha256=sha256(raw).hexdigest())


def basis():
    base,req,spec,scope=MATCH.probe.REG.build()
    reg=MATCH.probe.REG
    oracle_pin,oracle=reg.control(base,reg.SAMPLE/'EXPECTED_READY.json',reg.EXPECTED_SHA)
    stc,stc_pins,checker=reg.bind_stc(base,scope['prespecified'],oracle_pin,oracle,execute_checker=True)
    targets={int(n):days for n,days in spec['targets'].items()}
    need(len(targets)==44 and sum(len(v) for v in targets.values())*316==3208032
         and len(targets[CAPACITY_NATIVE])*316==79632,'ADOPTED_BUCKET_AND_CAPACITY_EXACT_KEYS')
    return base,req,spec,scope,oracle_pin,oracle,stc,stc_pins,checker,targets


def plan_object():
    base,req,spec,scope,oracle_pin,oracle,stc,stc_pins,checker,targets=basis()
    schedule={str(n):dict(days=days,keys=316*len(days)) for n,days in sorted(targets.items())}
    result=dict(status='ANNUAL_AND_CAPACITY_CANDIDATES_NOT_ACTIVATED',base_scope=scope,
         real_prepared_parts=req['parts'],real_prepared_encoded_bytes=sum(p['bytes'] for p in req['parts']),
         component_definition_count=265,components=316,native_schedule=schedule,
         full=dict(eligible_natives=44,keys=3208032,state='WAITING_FOR_NATIVE_CAPACITY_AND_ROOT_ADOPTION'),
         capacity=dict(native=CAPACITY_NATIVE,dates=252,keys=79632,formal_coverage_credit=0),
         original_expectation=oracle_pin,stc=stc_pins,ordered_dependencies=oracle['ordered_dependencies'],
         storage_chunk_dates=4,required_stage='calculation_correctness_only',quote_opens_in_plan=0,effects=False)
    return result


def job(selection,authority_ref):
    base,req,spec,scope,oracle_pin,oracle,stc,stc_pins,checker,targets=basis()
    if selection=='capacity':
        targets={CAPACITY_NATIVE:targets[CAPACITY_NATIVE]}
    permitted=pin(HERE/'ANNUAL_PLAN.json')
    task,family,out,path=PROFILE[selection]
    receipt=json.loads(base.consume(authority_ref,32<<10))
    need(authority_ref['path']==str(path) and receipt==dict(
         status='APPROVED_PRICE265_ANNUAL_ADAPTER_RUN',selection=selection,
         plan=permitted,output=str(out),code=[pin(HERE/f) for f in ('annual.py','compact.py','entry.py')],
         output_cap=receipt['output_cap'],effects=False)
         and type(receipt['output_cap']) is int and 0<receipt['output_cap']<=4<<30,
         'CONTROLLER_EXACT_ANNUAL_RELEASE')
    req=req|dict(target_sha256=PRODUCER.digest({str(n):days for n,days in targets.items()}),
                 output_cap=receipt['output_cap'],chunk_days=4)
    return base,req,spec,oracle_pin,oracle,stc,checker,targets


def check_product(base,req,spec,oracle,stc,checker,targets,out,*,archive=None):
    if archive is None:
        product_pin,product_obj=base.pin,base.obj
    else:
        need(out==archive.logical_root,'ARCHIVE_WRONG_LOGICAL_PRODUCT')
        product_pin,product_obj=archive.pin,archive.obj
    _,codec,_,_=base.runtime(req)
    tally=Counter()
    samples={tuple(r['key']):r for r in oracle['expected_rows']+stc
             if int(r['key'][1].split(':')[1]) in targets and
                r['key'][0] in targets[int(r['key'][1].split(':')[1])]}
    wanted=16 if len(targets)==1 else 56
    need(len(samples)==wanted,'EXACT_CAPACITY_OR_FULL_B_SAMPLE_AXES')
    dependency_docs=json.loads(base.consume(oracle['ordered_dependencies'],16<<20))
    deps={tuple(r['key']):r['ordered_close_role_dependencies'] for r in dependency_docs if tuple(r['key']) in samples}
    need(deps.keys()==samples.keys(),'EXACT_B_LEAF_LISTS_FOR_SCOPE')
    cat={(s,c) for s,c in map(tuple,spec['catalog_components'])}
    found=set()
    root=product_obj(product_pin(out/'READY.json'))
    binding=product_obj(product_pin(out/'SCOPE.json'))
    expected=316*sum(len(d) for d in targets.values())
    need(root['binding']==binding and binding['schedule']==req['target_sha256']
         and binding['input']==req['input_manifest_sha256'] and root['keys']==expected and root['effects'] is False
         and [Path(ref['path']).parent.name for ref in root['natives']]==[str(n) for n in sorted(targets)],
         'CHECK_COMPLETE_BUCKET_NATIVE_INDEX')
    total=0
    for native,nref in zip(sorted(targets),root['natives'],strict=True):
        native_out=out/str(native)
        need(Path(nref['path'])==native_out/'READY.json','NATIVE_READY_PATH')
        nready=product_obj(nref)
        days=targets[native]
        order=list(reversed(range(0,len(days),req['chunk_days'])))
        need(len(nready['blocks'])==len(order) and nready['keys']==316*len(days)
             and nready['binding']==binding,'FULL_NATIVE_BLOCKS')
        book=Book(codec)
        coord=product_pin(native_out/'coordinate_window.parquet')
        window_options={} if archive is None else dict(read_payload=archive.read)
        window=codec.Window(codec.table_from_pin(coord,'window',16<<20,**window_options))
        state=Counter()
        for offset,ref in zip(order,nready['blocks'],strict=True):
            bloc=native_out/f'block_{offset:03}'
            slots=days[offset:offset+req['chunk_days']]
            need(Path(ref['path'])==bloc/'COMMIT.json','NATIVE_BLOCK_PATH')
            cm=product_obj(ref)
            need(cm['binding']==binding and cm['native']==native and cm['dates']==slots and cm['window']==coord,
                 'NATIVE_BLOCK_IDENTITY_AND_COORDINATES')
            def visit(row):
                need(row['actual_available_at'] is row['actual_published_at'] is None,'ACTUAL_CLOCK_MUST_REMAIN_UNKNOWN')
                k=tuple(row[x] for x in PRODUCER.KEY)
                if k in samples:
                    need(k not in found,'DUPLICATE_B_SAMPLE')
                    MATCH.probe.CHECK.compare_sample(row,samples[k],deps[k],tol=oracle['tolerance'],
                                                    check_stc=checker.check_result_certificate)
                    found.add(k)
            archive_options={} if archive is None else dict(archive=archive)
            keys,counts=read_committed(codec,cm,bloc,book,window,absorb=True,visit=visit,**archive_options)
            need(keys==expected_grid(cat,native,slots),'ALL_316_KEYS_EACH_DAY')
            total+=len(keys)
            state.update(counts)
        need(state==nready['states'],'NATIVE_STATUS_SUMMARY')
        tally.update(state)
    need(total==expected and tally==root['states'] and found==samples.keys(),'COMPLETE_BUCKET_AND_B_SAMPLE_CHECK')
    if archive is not None:
        archive.require_complete()
    return dict(structure=dict(mode='full',checked=total,expected=expected,differences=0),
        numeric=dict(mode='prespecified_sample',checked=len(found),expected=wanted,differences=0))


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('mode',choices=('plan','compute','check'))
    p.add_argument('args',nargs='*')
    a=p.parse_args()
    if a.mode=='plan':
        need(not a.args,'EXACT_METADATA_PLAN')
        with (HERE/'ANNUAL_PLAN.json').open('xb') as f:
            f.write(PRODUCER.wire(plan_object())+b'\n')
        return
    selection,auth,sha,out=a.args
    task,family,target,authority=PROFILE[selection]
    attempt=os.environ.get('PIPELINE_ATTEMPT','')
    need(attempt.isdecimal() and int(attempt)>0,'EXACT_SHARED_RUNTIME_ATTEMPT')
    receipt=STATE/'attempts'/task/f'{a.mode}-{int(attempt):03d}'/'receipt.json'
    identity=os.environ.get('PIPELINE_TASK_IDENTITY','')
    need(os.environ.get('PIPELINE_TASK_ID')==task and re.fullmatch('[0-9a-f]{64}',identity)
         and os.environ.get('PIPELINE_RECEIPT')==str(receipt) and Path(auth)==authority and Path(out)==target,
         'EXACT_SHARED_RUNTIME_SCOPE')
    claim=json.loads((receipt.parent/'worker_launched.json').read_bytes())
    need(claim['pid']==claim['pgid']==os.getppid(),'NATIVE_SCHEDULER_PARENT')
    authref=pin(authority)
    need(authref['sha256']==sha,'AUTHORITY_OUTSIDE_DECLARED_ARGV')
    base,req,spec,oracle_pin,oracle,stc,checker,targets=job(selection,authref)
    if a.mode=='compute':
        result=run(req,target,appointments=list(spec['appointments'].values()),targets=targets)
        need(result['complete'],'COMPLETE_ANNUAL_RESULT_REQUIRED')
        print(json.dumps(result),flush=True)
    else:
        counts=check_product(base,req,spec,oracle,stc,checker,targets,target)
        artifact=pin(target/'READY.json')
        native_stc=sum(x['state']=='FINITE' for x in stc if int(x['key'][1].split(':')[1]) in targets)
        reply=dict(schema_version=1,task_id=task,task_identity=identity,status='passed',complete=True,
             scope=dict(stage='calculation_correctness_only',efficacy_authorized=False,family=family,
                        kind='program_validation' if selection=='capacity' else 'bucket_year',
                        full_history_completion_credit=False),
             observed=dict(counts=counts,versions=dict(format='NATIVE_SHARED_COMPACT_V1',stc=req['stc_profile']),
                           pins=[artifact,oracle_pin,authref],finite_stc_samples=native_stc),
             comparison=dict(mode='exact',passed=True),artifacts=[artifact],
             limitations=['Program validation or one adopted bucket-year only.'])
        draft=receipt.with_suffix('.pending')
        with draft.open('xb') as f:
            f.write(PRODUCER.wire(reply)+b'\n')
            f.flush()
            os.fsync(f.fileno())
        os.link(draft,receipt)
        draft.unlink()


if __name__=='__main__':
    main()
