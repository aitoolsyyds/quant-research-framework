"""Use A104's actual ticket publisher against B118 and frozen B108 controls."""
from copy import deepcopy
from hashlib import sha256
import json
import os
from pathlib import Path
import sys
from types import ModuleType

import handoff as h

def main():
    fixture=h.HERE/'artificial_v2'
    fixture.mkdir()
    control=fixture/'control'
    control.mkdir()
    actual_a104,actual_plan,actual_ctl=h.A104,h.PLAN,h.CTL
    paths=[]
    def guard(event,args):
        if event=='open' and isinstance(args[0],(bytes,str,os.PathLike)):
            p=Path(os.fsdecode(args[0]))
            if p.suffix in {'.parquet','.gz','.zip','.npz','.arrow'} and not p.is_relative_to(fixture):
                paths.append(str(p));raise AssertionError('NO_REAL_PAYLOAD')
    sys.addaudithook(guard)
    checks=[]
    def check(name, condition):
        assert condition,name
        checks.append(name)
    def rejects(name,call):
        try: call()
        except (ValueError,FileExistsError,BlockingIOError):
            checks.append(name);return
        raise AssertionError(name)
    h.CTL=control
    own=h.pin(Path(h.__file__).resolve(),Path(h.__file__).read_bytes())
    choice=dict(mode='SERIAL_AFTER_COMPLETE_YEAR',max_parallel=1,efficacy=False,comparator=own,
                automatic_numeric_comparison_authorized=True)
    template=json.loads((actual_a104/'root_index_template.json').read_bytes())
    val=deepcopy(template)
    archive=val['archive']
    bucket=3; year=2010; slot=bucket,year; label=h.tag(slot)
    val.update(status='A101_EXACT_WAVE_JOBS_RELEASED',comparison=choice)
    wave=json.loads((actual_plan/'wave_plan.json').read_bytes())
    jobs={(j['bucket'],j['year']):j for j in wave['ordered_jobs']}
    val['releases']=[dict(path=str(control/f'virtual_{h.tag(s)}.json'),bytes=1,sha256='1'*64,
                          bucket=s[0],year=s[1],keys=j['expected_keys']) for s,j in jobs.items()]
    expected={}
    for b in (3,4):
        p=h.NUM/'B_MONTH61后续60桶通用独立预期准备_v101'/'wave_03_04_public_v116'/f'bucket_{b:02}'/'EXPECTED_READY.json'
        expected[str(b)]=dict(path=str(p),bytes=1,sha256=str(b)*64)
    val['bucket_independent_expected_ready']=expected
    idx=control/'exact_artificial_wave.json'
    rp=h.atomic(idx,val)
    root,config,production=h.open_root(h.Controls(),idx,rp['sha256'])
    check('actual_A104_code_and_plan_32_exact_jobs',root==rp and production==jobs and config['keys']==886452)
    check('explicit_comparator_code_adoption_is_exact',config['comparison']==choice)
    def bad_index(name,mutate):
        bad=deepcopy(val);mutate(bad)
        p=control/f'{name}.json';r=h.atomic(p,bad)
        rejects(name,lambda:h.open_root(h.Controls(),p,r['sha256']))
    bad_index('production_only_index_cannot_compare',lambda v:v['comparison'].update(automatic_numeric_comparison_authorized=False))
    bad_index('comparator_hash_mismatch',lambda v:v['comparison']['comparator'].update(sha256='9'*64))
    bad_index('effects_not_allowed',lambda v:v.update(effect_authorized=True))
    bad_index('absent_annual_slot',lambda v:v['releases'].pop())
    bad_index('duplicate_annual_slot',lambda v:v['releases'].__setitem__(1,v['releases'][0]))
    bad_index('formal_keys_cannot_drift',lambda v:v['releases'][0].update(keys=1))
    bad_index('wrong_A104_version',lambda v:v['A104_manifest'].update(sha256='a'*64))
    bad_index('oracle_folder_outside_B117',lambda v:v['bucket_independent_expected_ready']['3'].update(path=str(control/'EXPECTED_READY.json')))
    rejects('invalid_index_sha',lambda:h.open_root(h.Controls(),idx,'0'*64))
    rejects('cross_wave_slot',lambda:h.expected_paths(archive,(5,2010)))

    ac=h.Controls()
    code_pin,=json.loads(ac.declared(val['A104_manifest'],actual_a104/'code_manifest.json',h.CODE_SHA))['files']
    src=actual_a104/'wave_run.py'
    producer=ModuleType('_b118_A104_artificial_producer')
    producer.__file__=str(src)
    exec(compile(ac.declared(code_pin,src),str(src),'exec'),vars(producer))
    h.A104=fixture/'producer'
    h.PLAN=h.A104/'waves/b03_b04_2010_2025'
    folder,native=h.expected_paths(archive,slot)
    folder.mkdir(parents=True)
    native.mkdir(parents=True)
    owner=fixture/'owned_run'
    part=owner/'baseline/H1_01'
    part.mkdir(parents=True)
    coords=owner/'native_coordinates'
    coords.mkdir()
    n=80003
    key='b'*64
    plan=dict(exact_scope=dict(native_ids=[n]),phase_keys=dict(H1=dict(keys=2,microbatches=[
        dict(sequence=1,keys=2,native_ids=[n],expected_canonical_key_sha256=key)])))
    plan_ref=h.atomic(control/'artificial_plan.json',plan)
    prepared_ref=dict(path=str(control/'virtual_prepared.json'),bytes=1,sha256='7'*64)
    release=dict(run_path=str(owner),batch_plan=plan_ref,prepared_manifest=prepared_ref,
                 independent_expectations_sha256=expected['3']['sha256'])
    release_ref=h.atomic(control/'artificial_release.json',release)
    argv=['ARTIFICIAL_BINARY','--release',release_ref['path']]
    process_id=8399
    outlog=native/f'native_{label}.log'
    outlog.write_bytes(b'ARTIFICIAL producer fixture')
    exit_ref=h.atomic(native/f'exit_{label}.json',dict(year=label,exit=0,argv=argv,release=release_ref['path'],
             release_sha256=release_ref['sha256'],pid=process_id,pty='ARTIFICIAL'))
    tables={}
    for k in ('facts','dictionaries','atoms','paths','derived','graphs','states'):
        p=part/f'{k}.parquet';p.write_bytes(b'ARTIFICIAL non-value placeholder');tables[k]=h.pin(p,b'ARTIFICIAL non-value placeholder')
    coordinate=[]
    for ext in ('parquet','json'):
        p=coords/f'{n}.{ext}';p.write_bytes(b'ARTIFICIAL non-value placeholder');coordinate.append(h.pin(p,b'ARTIFICIAL non-value placeholder'))
    identity='8'*64
    # The producer schema tag is present solely in this artificial control fixture.
    commit_ref=h.atomic(part/'commit.json',dict(part='H1_01',phase='H1',identity=identity,result_origin='REAL',
             complete_wire_match=True,keys=2,key_sha256=key,files=tables,coordinate_pins=coordinate[:1]))
    members=[*tables.values(),*coordinate,commit_ref]
    product=dict(bucket=bucket,year=year,job_id=label,native_exit=0,pid=process_id,pty='ARTIFICIAL',
                 native_scheduler_receipt=exit_ref,release=release_ref,run_path=str(owner),
                 identity=identity,key_sha256=key,actual_keys=2,expected_keys=2,exact_planned_keys=True,
                 phase_keys={'H1':2},plan=plan_ref,prepared_input=prepared_ref,states={'SOURCE_NULL':2},
                 commits=[dict(part='H1_01',phase='H1',commit=commit_ref,key_sha256=key,keys=2,states={'SOURCE_NULL':2})],
                 output_pins=members,output_pinned_bytes=sum(r['bytes'] for r in members))
    prod=h.atomic(folder/'production_result.json',dict(status=producer.PRODUCED,efficacy_started=False,
             independent_numerical_acceptance=False,independent_expectations_sha256=expected['3']['sha256'],batches=[product]))
    manifest=h.atomic(folder/'delivery_manifest.json',dict(status=producer.PRODUCED,raw_copies=0,
              files=[prod,exit_ref,h.pin(outlog,outlog.read_bytes())]))
    h.atomic(folder/'RESULT_READY.json',dict(status=producer.PRODUCED,result=prod,manifest=manifest))
    pd=dict(expected_keys=2,expected_key_sha256=key,oracle_anchor_count=1,oracle_anchor_sha256='6'*64,
            release_template=dict(run_path=str(owner)))
    native_job=dict(year=label,bucket=bucket,calendar_year=year,argv=argv,release=release_ref['path'],release_sha256=release_ref['sha256'])
    ticket=producer.annual_ticket(root,choice,native_job,pd,folder.parent,native.parent)
    ticket_path=folder/'comparison_ticket.json'
    ticket_ref=h.atomic(ticket_path,ticket)
    t,fr=h.parse_ticket(h.Controls(),ticket_path,root,choice,slot,expected['3'],archive)
    check('authentic_A104_ticket_publisher_to_B118',t==ticket and fr==ticket_ref)
    rejects('cross_year_ticket_before_open',lambda:h.parse_ticket(h.Controls(),ticket_path,root,choice,(4,2010),expected['4'],archive))
    rejects('wrong_expected_ready',lambda:h.parse_ticket(h.Controls(),ticket_path,root,choice,slot,expected['4'],archive))
    rejects('different_wave_index',lambda:h.parse_ticket(h.Controls(),ticket_path,rp|dict(sha256='9'*64),choice,slot,expected['3'],archive))
    w=h.engine(h.Controls(),t,fr,slot,pd,archive,fixture/'comparison')
    w.CTL=control  # Synthetic controller root belongs only to the fixture.
    b,y,i=w.identity(w.adopt(ticket_path,fr['sha256']))
    check('original_B108_identity_accepts_only_bound_A104_ticket', (b,y)==slot and i['job_id']==label and w.A101==h.A104)
    rejects('B108_adoption_cannot_switch_ticket',lambda:w.adopt(ticket_path,'a'*64))
    summary=dict(full_keys=2,full_sha=key,sample_keys=1,sample_sha='6'*64,parts=1)
    record=dict(plan=plan,release=release,release_ref=release_ref)
    ctx=dict(bucket=bucket,year=year,wave=h.PLAN/'wave_plan.json',
             job=dict(argv_after_release=['ARTIFICIAL_BINARY','--release','<exact_controller_release_path>']))
    test_ctx=ctx|dict(expected=expected['3'],rows=1,summary=summary,ranges=[[0,1]],
                      year=year,home=fixture,sample_total=1)
    _,v=w.engine_for(test_ctx)
    class MemoryControls:
        @staticmethod
        def json(path,pin):
            return json.loads(w.read(path,pin))
    actual,bound=w.open_product(MemoryControls(),v,ctx,i,record,summary,year)
    check('original_B108_B76_native_and_commit_checks_used',actual==product and bound[2]==ticket['commits'] and len(bound[1])==9)
    changed=deepcopy(t);changed['commits'][0]['sha256']='9'*64
    rejects('ticket_commit_hash_must_equal_original_b76_closure',lambda:h.check_commit_closure(changed,bound,owner))
    rejects('exact_formal_axis_in_original_path',lambda:w.open_product(MemoryControls(),v,ctx,i,record,summary|dict(sample_keys=2),year))
    check('previous_unfinished_does_not_replay',h.state_action(dict(ticket=fr),None,fr)=='PREVIOUS_ATTEMPT_PRESERVED')
    check('same_terminal_is_idempotent',h.state_action(dict(ticket=fr),dict(ticket=fr,status='VERIFIED'),fr)=='ALREADY_VERIFIED')
    rejects('changing_ticket_cannot_reuse_attempt',lambda:h.state_action(dict(ticket=fr),None,fr|dict(sha256='9'*64)))
    good=dict(status=w.PASS,readset_sha256=fr['sha256'],labels_or_effects=0,years={str(year):dict(
              full_keys=2,sample_keys=1,differences=dict(structure=0,sample=0))})
    check('native_success_and_zero_differences_required',h.receipt_verified(good,0,fr['sha256'],year,pd)
          and not h.receipt_verified(good,1,fr['sha256'],year,pd)
          and not h.receipt_verified({},0,fr['sha256'],year,pd))
    check('no_real_body_open_or_dispatch',paths==[])
    result=dict(status='ARTIFICIAL_A104_TO_B108_HANDOFF_PASS',pid=os.getpid(),checks=checks,
                real_payload_opens=0,numeric_calls=0,real_dispatches=0,effects=False,
                actual_A104_plan_sha256=h.PLAN_SHA,actual_B108_kernel_sha256=h.KERNEL_SHA)
    o=h.atomic(h.HERE/'public_test_result.json',result)
    print(json.dumps(dict(pid=os.getpid(),checks=len(checks),receipt=o),ensure_ascii=False),flush=True)

if __name__=='__main__':
    main()
