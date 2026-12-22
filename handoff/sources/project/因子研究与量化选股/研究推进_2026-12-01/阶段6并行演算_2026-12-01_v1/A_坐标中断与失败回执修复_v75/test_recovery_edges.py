"""Exercise the two C84 faults in the A75 launcher with synthetic inputs only."""
from contextlib import ExitStack
from datetime import date
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import sys
from types import SimpleNamespace

import pyarrow as pa
import thinrunner as runner

HERE=runner.H


def read(path):
    return json.loads(path.read_bytes())


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def cut_coordinate(root):
    save=runner.save

    def stop_before_marker(path,value):
        if path.parent==root/'native_coordinates' and path.suffix=='.json':
            assert path.with_suffix('.parquet').is_file() and not path.exists()
            print(json.dumps(dict(stage='C84_PARQUET_PRESENT_MARKER_ABSENT',
                                  pid=os.getpid(),path=str(path))),flush=True)
            os._exit(91)
        save(path,value)

    runner.save=stop_before_marker
    sys.argv=['thinrunner.py','--artificial','--run-dir',str(root),'--phase','H1']
    runner.main()


def run_child(entry,args,log,expected):
    cmd=[sys.executable,'-B','-u',str(entry),*args]
    env=dict(os.environ,OPENBLAS_NUM_THREADS='2',OMP_NUM_THREADS='2',POLARS_MAX_THREADS='2')
    result=subprocess.run(cmd,env=env,cwd=HERE,capture_output=True)
    log.write_bytes(result.stdout+result.stderr)
    assert result.returncode==expected,result.stderr.decode()
    return dict(command=cmd,native_exit=result.returncode,log=str(log),
                stdout=[json.loads(line) for line in result.stdout.splitlines()])


def orphan_cli():
    target=HERE/'run_a75_coordinate_interruption'
    stop=run_child(Path(__file__),['cut-coordinate',str(target)],HERE/'coordinate_forced_exit.log',91)
    event=stop['stdout'][-1]
    assert event['stage']=='C84_PARQUET_PRESENT_MARKER_ABSENT'
    marker=Path(event['path'])
    coord=marker.with_suffix('.parquet')
    before=coord.stat(),digest(coord)
    assert not marker.exists() and not list((target/'committed').iterdir())
    recovered=run_child(HERE/'thinrunner.py',['--artificial','--run-dir',str(target),'--phase','H1'],
                        HERE/'coordinate_actual_resume.log',0)
    assert coord.stat().st_ino==before[0].st_ino and coord.stat().st_mtime_ns==before[0].st_mtime_ns
    assert digest(coord)==before[1]==read(marker)['sha256']
    assert read(marker)['path']==str(coord) and read(marker)['bytes']==coord.stat().st_size
    baseline=HERE/'run_a75_artificial_v1'/'committed'
    fields=('keys','key_sha256','states')
    compare={}
    for commit in sorted((target/'committed').glob('H1_*/commit.json')):
        reference=read(baseline/commit.parent.name/'commit.json')
        current=read(commit)
        assert all(reference[key]==current[key] for key in fields)
        compare[commit.parent.name]=current['keys']
    assert sorted(compare.values())==[122,366]
    return dict(interrupt=stop,resume=recovered,unchanged_inode_and_content=True,
                original_sha256=before[1],adopted_marker_sha256=digest(marker),h1_key_parts=compare)


def invalid_sidecars(scratch):
    codec=runner.Inputs().import_member('codec',runner.A71,'codec.py')
    local=runner.LocalCodec.__new__(runner.LocalCodec)
    local.codec=codec
    local.dir=scratch
    local.opts={}
    local.a72=SimpleNamespace(exact_table=lambda l,r:l.equals(r,check_metadata=True))
    table=pa.table({'source_namespace_id':pa.array([1],pa.uint8()),
                    'carrier_physical_ordinal':pa.array([7],pa.uint64()),
                    'source_row_id':pa.array([9],pa.uint64()),
                    'native_security_id':pa.array([42],pa.int64()),
                    'date':pa.array([date(2010,1,29)],pa.date32()),
                    'assumed_available_at':pa.array([1265058000000000],pa.int64())})
    complete,_=local.sidecar(42,table)
    path=Path(complete['path'])
    marker=path.with_suffix('.json')
    assert local.sidecar(42,table)[0]==complete

    def reject(label,operation,exc_type,message):
        try:
            operation()
        except exc_type as error:
            assert message in str(error),(label,str(error))
        else:
            raise AssertionError(label)
        return label

    # Remove only the marker of a newly-made, artificial fixture.
    marker.rename(marker.with_suffix('.retained_fixture'))
    wrong=table.set_column(2,'source_row_id',pa.array([10],pa.uint64()))
    cases=[reject('orphan_different_original_ordinal',lambda:local.sidecar(42,wrong),
                  ValueError,'NATIVE_SHARED_COORDINATES_CHANGED')]
    assert digest(path)==complete['sha256'] and not marker.exists()
    cases.append(reject('wrong_native_in_expected_input',lambda:local.sidecar(43,table),
                        ValueError,'EXACT_NATIVE_COORDINATE_OWNER'))
    path.rename(path.with_suffix('.retained_fixture'))
    path.write_bytes(b'not parquet')
    cases.append(reject('invalid_orphan_parquet',lambda:local.sidecar(42,table),
                        pa.ArrowInvalid,'Parquet'))
    assert path.read_bytes()==b'not parquet' and not marker.exists()
    marker.write_text('{}')
    cases.append(reject('marker_disagrees_with_body',lambda:local.sidecar(42,table),
                        ValueError,'NATIVE_SHARED_COORDINATE_MARKER_MISMATCH'))
    assert marker.read_text()=='{}' and path.read_bytes()==b'not parquet'
    return cases


def budget(scratch):
    old=(runner.H,runner.OWNED_OUTPUT_CAP,runner.FAILURE_RESERVE)
    runner.H=scratch
    runner.OWNED_OUTPUT_CAP=128*1024
    runner.FAILURE_RESERVE=16*1024
    (scratch/'synthetic-normal-output').write_bytes(bytes(112*1024))
    try:
        try:
            with runner.record_run_failure(scratch,'H1',False,[]):
                runner.save(scratch/'ordinary.json',{'artificial':True})
        except ValueError as error:
            assert str(error)=='A75_NORMAL_OUTPUT_CAP' and not getattr(error,'__notes__',[])
        else:
            raise AssertionError('normal write consumed the reserve')
        assert not (scratch/'ordinary.json').exists()
        receipts=list(scratch.glob('failed_H1_*.json'))
        assert len(receipts)==1 and receipts[0].stat().st_size<=runner.FAILURE_RECEIPT_CAP
        prior=digest(receipts[0])
        data=read(receipts[0])
        assert data['failure_type']=='ValueError' and 'A75_NORMAL_OUTPUT_CAP' in data['traceback']
        assert data['pid']==os.getpid() and runner.owned_bytes()<=runner.OWNED_OUTPUT_CAP
        runner.FAILURE_RESERVE=receipts[0].stat().st_size
        original=RuntimeError('ORIGINAL_ERROR_MUST_SURVIVE')
        try:
            with runner.record_run_failure(scratch,'H2',False,[]):
                raise original
        except RuntimeError as error:
            assert error is original and any('A75_FAILURE_RECEIPT_RESERVE_CAP' in n for n in error.__notes__)
        else:
            raise AssertionError('failure swallowed')
        assert list(scratch.glob('failed_*.json'))==receipts and digest(receipts[0])==prior
        runner.FAILURE_RESERVE=old[2]
        failure=ValueError('ORIGINAL_RUN_ERROR')
        cache=SimpleNamespace(close=lambda:(_ for _ in ()).throw(RuntimeError('SYNTHETIC_CACHE_CLOSE_ERROR')))
        try:
            with ExitStack() as resources:
                resources.callback(runner.close_cache,cache)
                raise failure
        except ValueError as e:
            assert e is failure and any('SYNTHETIC_CACHE_CLOSE_ERROR' in n for n in e.__notes__)
        return dict(ordinary_exhaustion='A75_NORMAL_OUTPUT_CAP',published_failure=dict(
                    path=str(receipts[0]),bytes=receipts[0].stat().st_size,sha256=prior),
                    exhausted_failure_reserve_preserved_original=True,
                    cache_close_failure_preserved_original=True,overwrote_existing_receipt=False)
    finally:
        runner.H,runner.OWNED_OUTPUT_CAP,runner.FAILURE_RESERVE=old


def main():
    if len(sys.argv)==3 and sys.argv[1]=='cut-coordinate':
        cut_coordinate(Path(sys.argv[2]))
        raise AssertionError('C84 injection was not reached')
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    outer=HERE/'synthetic_fault_evidence'
    outer.mkdir()
    orphan=outer/'bad_sidecars'
    orphan.mkdir()
    cap=outer/'output_cap'
    cap.mkdir()
    result=dict(status='A75_C84_TWO_FAILURE_PATHS_PASS',pid=os.getpid(),
                orphan=orphan_cli(),orphan_rejections=invalid_sidecars(orphan),
                budget=budget(cap),real_body_reads=0,real_factor_calls=0,peak_rss_bytes=runner.rss())
    (HERE/'c84_regression_result.json').write_bytes(runner.canonical(result)+b'\n')
    print(json.dumps(dict(stage=result['status'],pid=result['pid'],real_body_reads=0),ensure_ascii=False),flush=True)


if __name__=='__main__':
    main()
