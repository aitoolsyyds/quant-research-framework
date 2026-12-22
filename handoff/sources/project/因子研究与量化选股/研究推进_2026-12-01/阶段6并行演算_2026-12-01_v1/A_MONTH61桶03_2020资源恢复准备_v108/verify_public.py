"""Proof of checksum-preserving prefix reuse using the frozen A92 artificial run."""
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import json
import os
import sys

import recover as r


def reject(fn, label):
    try:
        fn()
    except (ValueError, KeyError, FileNotFoundError):
        return label
    raise AssertionError(label)


def main():
    plan,pin,options,runtime=r.config()
    base=Path(plan['frozen_a92']['path']).parent
    fixture=base/'run_artificial_00_2010_v2'
    binary_reads=[]
    with TemporaryDirectory(dir=r.HERE,prefix='public_fixture_') as temp:
        td=Path(temp).resolve()
        def audit(event,args):
            if event=='open' and isinstance(args[0],(str,bytes,os.PathLike)):
                p=Path(os.fsdecode(args[0]))
                if p.suffix in {'.parquet','.arrow','.gz','.csv','.npz','.zip'}:
                    assert p.is_relative_to(fixture/'baseline') or p.is_relative_to(fixture/'native_coordinates') or p.is_relative_to(td),p
                    if not args[2] & (os.O_WRONLY|os.O_RDWR|os.O_CREAT):
                        binary_reads.append(str(p))
        sys.addaudithook(audit)
        notes_real,tables_real,marks_real=r.prepare_prefix(plan)
        assert len(notes_real)==2 and sum(x['bytes'] for x in tables_real.values())==plan['existing_parquet_bytes']
        assert not binary_reads
        m,count=r.reuse_a92(plan,options,dict(fixture=True,actual_recovery_runtime=runtime))
        rss=m.rss
        m.rss=lambda:2183970816
        assert m.local_room(td)>0
        m.rss=lambda:3221225472
        tests=[reject(lambda:m.local_room(td),'recovery_budget_is_strict_at_3GiB')]
        m.rss=rss
        tests.append(reject(lambda:m.PreparedCache.native(None,0,'1900-01-01'),'wrong_native_rejected_before_cache'))
        tests.append(reject(lambda:r.bind_release(td/'forged.json','0'*64,plan,(pin,runtime),options,{}),
                            'unreleased_local_file_cannot_authorize_real_recovery'))
        assert count()[0]==0
        inp_path=fixture/'synthetic_input/input.json'
        raw,inp_ref=r.read(inp_path)
        supplied=json.loads(raw)
        inv=json.loads((fixture/'invocation_baseline_36298.json').read_bytes())
        artificial_identity=inv['identity']
        assert inv['origin']==m.CALC_ART and inv['original_quote_opens']==0
        tags=('H1_01','H2_01')
        notes={tag:json.loads((fixture/'baseline'/tag/'commit.json').read_bytes()) for tag in tags}
        tables={}; markers={}
        for tag,note in notes.items():
            assert note['identity']==artificial_identity and note['result_origin']==m.CALC_ART
            for ref in (*note['files'].values(),*note['coordinate_pins']):
                p=Path(ref['path'])
                assert p.is_relative_to(fixture)
                tables[p]=ref
            for ref in note['coordinate_pins']:
                p=Path(ref['path']).with_suffix('.json')
                assert json.loads(p.read_bytes())==ref
                markers[p]=ref
        fresh=td/'run_artificial_recovery'
        test_plan=dict(original_run=str(fixture),fresh_run=str(fresh),
                       original_wire_identity=artificial_identity,known_prefix_keys=1220)
        seed=r.stage_prefix(test_plan,(notes,tables,markers),{'artificial':True})
        assert len(binary_reads)==len(tables)
        tests.append(reject(lambda:r.stage_prefix(test_plan,(notes,tables,markers),{}),
                            'staged_prefix_is_not_overwritten'))
        bad=tables.copy()
        bad_path=next(iter(bad))
        bad[bad_path]=bad[bad_path]|{'sha256':'0'*64}
        denied=td/'run_wrong_source_checksum'
        tests.append(reject(lambda:r.stage_prefix(test_plan|{'fresh_run':str(denied)},(notes,bad,markers),{}),
                            'old_table_digest_change_cannot_publish'))
        assert not denied.exists()
        checked=tuple(seed['rebased_copy_pins'].values())
        for ref in checked:
            r.read(Path(ref['path']),ref)

        # Use the original verifier and run_phase, including canonical decoding and
        # the original identity hash. All mathematical inputs here are artificial.
        m.H=td
        rx=m.Inputs()
        engine=m.calculation_engine(rx,m.CALC_ART)
        input_bindings=dict(public_fixture=inp_ref['sha256'],
                            fixture_code=sha256((base/'artificial_fixture.py').read_bytes()).hexdigest())
        cache=SimpleNamespace(cache_physical_events=[],cache_decode_bytes=0,encoded_bytes=0)
        invoked=m.run_phase(fresh,'baseline',rx,engine,supplied['plan'],cache,None,None,
                            supplied['geometry'],supplied['native_spec'],input_bindings,{})
        assert invoked['identity']==artificial_identity
        assert invoked['counts']['skipped_existing_keys']==1220
        assert invoked['counts'].get('new_keys',0)==invoked['counts'].get('engine_native_calls',0)==0
        assert invoked['checkpoint_owned_read_bytes']>0
        for ref in checked:
            r.read(Path(ref['path']),ref)
        assert all(Path(p).is_relative_to(fixture) or Path(p).is_relative_to(td) for p in binary_reads)
    result=dict(status='PASS_ARTIFICIAL_PREFIX_RESUME_AND_PUBLIC_PLAN_ONLY',pid=os.getpid(),
         checked_artificial_reused_keys=1220,artificial_new_keys=0,artificial_new_engine_calls=0,
         artificial_decoded_checkpoint_bytes=invoked['checkpoint_owned_read_bytes'],
         test_artificial_origin_preserved=True,artificial_input_control=inp_ref,
         artificial_original_identity=artificial_identity,recovery_tests=tests,
         real_prepared_body_reads=0,real_checkpoint_body_reads=0,real_formula_calls=0,effects=0)
    print(json.dumps(r.publish(r.HERE/'public_verification.json',r.dump(result)),ensure_ascii=False),flush=True)


if __name__=='__main__':
    main()
