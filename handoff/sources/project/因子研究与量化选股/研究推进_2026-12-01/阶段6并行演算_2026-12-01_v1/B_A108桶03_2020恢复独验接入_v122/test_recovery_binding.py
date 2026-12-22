"""Verify actual recovery/control roots and a synthetic complete recovered inventory."""
from copy import deepcopy
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import sys

import compare_recovery as r

def main():
    w,_=r.original_kernel()
    pinned=lambda p:w.pin(p)
    note=dict(original_wave=pinned(r.INDEX),recovery_release=pinned(r.ACTIVE))
    assert note['original_wave']['sha256']==r.INDEX_SHA and note['recovery_release']['sha256']==r.ACTIVE_SHA
    opened=[]
    def watch(event,args):
        if event=='open' and isinstance(args[0],(str,bytes,os.PathLike)):
            p=Path(os.fsdecode(args[0]))
            if p.suffix in {'.parquet','.gz','.npz','.arrow','.zip'} and not p.is_relative_to(r.HERE):
                opened.append(str(p))
                raise AssertionError('NO_REAL_PAYLOAD')
            if p.name in {'recovery_completed.json','commit.json'} and not p.is_relative_to(r.HERE):
                raise AssertionError('NO_REAL_RECOVERY_OUTPUT')
    sys.addaudithook(watch)
    checks=[]
    def check(name,yes):
        assert yes,name
        checks.append(name)
    def rejects(name,call,needle):
        try: call()
        except ValueError as e: check(name,needle in str(e))
        else: raise AssertionError(name)
    c,ctx,_=r.context(w,note)
    active=ctx['annual']['release']
    check('actual_active_A108_and_frozen_B117_binding',ctx['summary']['full_keys']==26718
         and ctx['summary']['sample_keys']==1464 and active['prefix_wire_identity']=='75b3fec4523fe6a495f090aca7b90e7021d5803b87023f50e118997af1783a6f')
    _,v=w.engine_for(ctx)
    check('original_comparison_caps',v.CAPS==w.CAPS)
    with TemporaryDirectory(dir=r.HERE,prefix='artificial_recovery_') as tmp:
        owner=Path(tmp)
        r.A108=owner
        fresh=owner/'recovered'
        fresh.mkdir()
        active['run_path']=str(fresh)
        (fresh/'baseline').mkdir()
        (fresh/'native_coordinates').mkdir()
        pid=77234
        def save(p,data):
            p.write_text(json.dumps(data,sort_keys=True))
            return w.pin(p)
        invocation=save(fresh/f'invocation_baseline_{pid}.json',dict(identity=active['prefix_wire_identity'],
              counts=dict(skipped_existing_keys=3721,new_keys=22997)))
        product_files=[];commits=[];states={}
        plan=ctx['annual']['plan']
        for n in plan['exact_scope']['native_ids']:
            for ext in ('parquet','json'):
                p=fresh/'native_coordinates'/f'{n}.{ext}'
                p.write_bytes(b'artificial metadata-only payload placeholder')
                product_files.append(w.pin(p))
        for phase,cfg in plan['phase_keys'].items():
            for part in cfg['microbatches']:
                label=f'{phase}_{part["sequence"]:02d}'
                directory=fresh/'baseline'/label
                directory.mkdir()
                for table in ('facts','dictionaries','atoms','paths','derived','graphs','states'):
                    p=directory/f'{table}.parquet'
                    p.write_bytes(b'artificial metadata-only payload placeholder')
                    product_files.append(w.pin(p))
                state={'SOURCE_NULL':part['keys']}
                note_value=dict(part=label,phase=phase,keys=part['keys'],key_sha256=part['expected_canonical_key_sha256'],
                                plain_sha256='1'*64,states=state)
                commit=save(directory/'commit.json',note_value)
                commits.append(note_value|dict(commit=commit))
                product_files.append(commit)
                states['SOURCE_NULL']=states.get('SOURCE_NULL',0)+part['keys']
        completed=save(fresh/'recovery_completed.json',dict(pid=pid,status='RECOVERY_COMPUTED_AWAITING_INDEPENDENT_COMPARISON',
            original_wire_identity=active['prefix_wire_identity'],reused_keys=3721,new_keys=22997,total_keys=26718,
            effect_calls=0,measured_peak_rss=2**31+101,
            part_names=sorted(c['part'] for c in commits),invocation=invocation,
            execution=dict(controller_release=note['recovery_release'],actual_recovery_runtime=active['actual_recovery_runtime'],
                           recovery_wrapper=active['recovery_wrapper'],
                           checkpoint_identity_runtime=dict(sha256=active['runtime_config_sha256']))))
        argv=[str(r.NUM.parents[2]/'.venv-qlib/bin/python'),'-B','-u',active['recovery_wrapper']['path'],
              'run','--release',str(r.ACTIVE),'--release-sha256',r.ACTIVE_SHA]
        native_doc=dict(pid=pid,exit=0,recovery_release=note['recovery_release'],completed=completed,effects=False,argv=argv)
        native=save(owner/'native.json',native_doc)
        rt=note|dict(completed=completed,native_exit=native)
        body,p=r.bind_exit(w,c,rt,ctx)
        check('new_native_exit0_bind_does_not_use_historic_failure',body['total_keys']==26718 and p==pid)
        prior=save(owner/'old_failure.json',native_doc|dict(pid=r.ORIGINAL_PID,exit=1))
        rejects('old_native_failure_not_accepted_as_recovery',lambda:r.bind_exit(w,c,rt|dict(native_exit=prior),ctx),'NEW_NATIVE_EXIT0')
        bad_argv=save(owner/'bad_invocation.json',native_doc|dict(argv=argv[:-1]+['0'*64]))
        rejects('changed_actual_recovery_argv_rejected',lambda:r.bind_exit(w,c,rt|dict(native_exit=bad_argv),ctx),'NEW_NATIVE_EXIT0')
        inv=dict(status='A108_RECOVERY_RESULT_INVENTORY',effects=False,completed=completed,native_exit=native,
                 release=note['recovery_release'],identity=active['prefix_wire_identity'],run_path=str(fresh),
                 key_sha256=ctx['summary']['full_sha'],full_keys=26718,pid=pid,commits=commits,output_pins=product_files,
                 output_pinned_bytes=sum(f['bytes'] for f in product_files),
                 phase_keys={phase:s['keys'] for phase,s in plan['phase_keys'].items()},states=states)
        rp=save(owner/'inventory.json',inv)
        bound=r.bind_inventory(w,v,c,rt|dict(inventory=rp),ctx,body,p)
        check('original_B76_exact_complete_16_part_closure',len(bound[1][2])==16 and bound[0]['actual_keys']==26718)
        cut=save(owner/'partial.json',inv|dict(commits=commits[:-1]))
        rejects('partial_inventory_never_read_as_complete',lambda:r.bind_inventory(w,v,c,rt|dict(inventory=cut),ctx,body,p),
                'RECOVERY_INVENTORY_SPECIFIC')
        outside=save(owner/'wrong_old_root.json',inv|dict(run_path=str(fresh.parent/'old_attempt')))
        rejects('wrong_output_root_no_body_open',lambda:r.bind_inventory(w,v,c,rt|dict(inventory=outside),ctx,body,p),
                'RECOVERY_INVENTORY_SPECIFIC')
    check('no_actual_prepared_or_recovery_payload_reads',not opened)
    receipt=dict(status='PUBLIC_RECOVERY_BINDING_AND_ARTIFICIAL_CLOSURE_PASS',pid=os.getpid(),
                 checks=checks,real_result_opens=0,expected_value_opens=0,numeric_comparison_calls=0,effects=False)
    with (r.HERE/'public_test_result.json').open('x') as f:
        json.dump(receipt,f,indent=2);f.write('\n')
    print(json.dumps(receipt),flush=True)

if __name__=='__main__':
    main()
