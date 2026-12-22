"""Synthetic checks of exact selected A73 functions, without importing a runner."""
import ast
from datetime import date
from hashlib import sha256
import json
import os
from pathlib import Path
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

H=Path(__file__).resolve().parent
A=H.parent/'A_首完整桶年共享输入与薄接入_v73'
SCOPE=json.loads((H/'command_scope.json').read_bytes())
OUT={'checks':{}}
pa.set_cpu_count(2)
pa.set_io_thread_count(2)


def checked_code(name, requested, scope):
    body=(A/name).read_bytes()
    pin=SCOPE['four_files'][str(A/name)]
    assert len(body)==pin['bytes'] and sha256(body).hexdigest()==pin['sha256']
    tree=ast.parse(body, str(A/name))
    found=[x for x in tree.body if getattr(x,'name',None) in requested]
    assert {x.name for x in found}==set(requested)
    exec(compile(ast.Module(body=found,type_ignores=[]),str(A/name),'exec'),scope)


def check(name, cond, evidence=None):
    OUT['checks'][name]=dict(passed=bool(cond),evidence=evidence)
    if not cond:
        raise AssertionError(name)


def write(path, body):
    with path.open('xb') as f:
        f.write(body)


def main():
    scratch=H/'fixture_run1'
    scratch.mkdir()
    ns=dict(globals(),persist=write)
    checked_code('prepare_bucket.py',('need','canonical','sha','pin'),ns)
    checked_code('thinrunner.py',('verify_commit','LocalCodec','native_coords','check_table','write_table',
                                  'comparison_projection','expiry','staged_phase_axis'),ns)
    canon,sha=ns['canonical'],ns['sha']

    c=scratch/'part_01'
    c.mkdir()
    fake_key=[('201001',42,'source1','raw')]
    expected={'keys':1,'expected_canonical_key_sha256':sha(canon(fake_key))}
    body=dict(identity='scope',keys=1,key_sha256=expected['expected_canonical_key_sha256'],
              files={},coordinate_pins=[],phase='H1',part=c.name,complete_wire_match=True)
    (c/'commit.json').write_bytes(canon(body))
    got=ns['verify_commit'](c,'scope',expected)
    check('resume_verifier_accepts_missing_file_inventory_reproduced',
          got['keys']==1 and not list(c.glob('*.parquet')),dict(actual_parquets=0,claimed_keys=got['keys']))
    try:
        ns['verify_commit'](c,'different_scope',expected)
    except ValueError as e:
        check('resume_verifier_rejects_wrong_identity_control','COMMITTED_MICROBATCH_IDENTITY' in str(e))
    else:
        raise AssertionError('identity mismatch accepted')

    coords=pa.table({
        'source_namespace_id':pa.array([1],pa.int64()),
        'carrier_physical_ordinal':pa.array([7],pa.int64()),
        'source_row_id':pa.array([19],pa.int64()),
        'native_security_id':pa.array([42],pa.int64()),
        'date':pa.array([date(2010,1,29)],pa.date32()),
        'assumed_available_at':pa.array([1265058000000000],pa.int64()),
    })
    cnames=('namespace','carrier','source_row_id','native_security_id','date','assumed_available_at')
    schema=pa.schema([pa.field(n,pa.int32() if n=='date' else pa.int64()) for n in cnames])
    sink=scratch/'native_coordinates'
    sink.mkdir()
    local=ns['LocalCodec'].__new__(ns['LocalCodec'])
    local.dir=sink
    local.codec=SimpleNamespace(CARRIER_NAMES=cnames,SCHEMAS={'coordinates':schema})
    local.a72=SimpleNamespace(exact_table=lambda a,b:a.equals(b,check_metadata=True))
    local.opts={}
    after_write=[]
    def fail_at_marker(path, ref):
        after_write.append({'published_parquet':path.with_suffix('.parquet').is_file(),
                            'published_marker':path.is_file()})
        raise InterruptedError('C84 synthetic stop before sidecar marker')
    ns['save']=fail_at_marker
    try:
        local.sidecar(42,coords)
    except InterruptedError:
        check('parquet_publication_precedes_marker_reproduced',after_write==[dict(published_parquet=True,published_marker=False)],after_write)
    else:
        raise AssertionError('fault point not reached')
    ns['save']=lambda path,ref:write(path,canon(ref))
    try:
        local.sidecar(42,coords)
    except ValueError as e:
        check('sidecar_post_interruption_resume_rejected_reproduced','UNCOMMITTED_NATIVE_COORDINATE_CANDIDATE' in str(e),str(e))
    else:
        raise AssertionError('orphan accepted')
    # The normal synthetic coordinate writer/reader path still works on a clean native ID.
    a,_=local.sidecar(43,coords)
    b,_=local.sidecar(43,coords)
    check('clean_sidecar_write_and_reuse_control',a==b and Path(a['path']).is_file())

    r={'raw_value':0.0,'raw_kind':'float64','dependency_locators':['p1','p2','p1']}
    projected=ns['comparison_projection'](r)
    changed=ns['comparison_projection'](dict(r,raw_value=-0.0))
    check('f64_sign_and_ordered_duplicate_locators_visible_in_jan_projection',
          projected['raw_bits']=='0000000000000000' and changed['raw_bits']=='8000000000000000'
          and projected['dependency_locators']==['p1','p2','p1'])
    cap=ns['expiry'](pa.array([date(2010,1,29),date(2010,2,1),None],pa.date32()),'2010-01-29')
    check('native_date_filter_inclusive_drops_future_and_null',cap.to_pylist()==[True,False,False])

    two=[('201001',42,'source1','raw'),('201007',42,'source1','raw')]
    def phase(k):
        p,n,*_=k
        dig=sha(canon([k]))
        return dict(periods=[p],microbatches=[dict(native_ids=[n],keys=1,sequence=1,expected_canonical_key_sha256=dig)],keys=1,key_sha256=dig)
    plan=dict(exact_scope=dict(source_ids=['source1'],membership={'201001':[42],'201007':[42]},keys=2,
                               native_ids=[42],canonical_keys_sha256=sha(canon(two))),
              phase_keys=dict(H1=phase(two[0]),H2=phase(two[1])))
    check('H1_H2_axis_exact_union_control',ns['staged_phase_axis'](plan)==two)
    plan['phase_keys']['H2']=phase(two[0])
    try:
        ns['staged_phase_axis'](plan)
    except ValueError as e:
        check('duplicate_H1_H2_axis_rejected_control','EXACT_PHASE_KEYS' in str(e))
    else:
        raise AssertionError('duplicate union accepted')


if __name__=='__main__':
    print(f'C84 local probe PID {os.getpid()}',flush=True)
    main()
    OUT.update(pid=os.getpid(),old_actual_data_opens=0,real_formula_calls=0,efficacy_calls=0)
    write(H/'local_result.json',json.dumps(OUT,ensure_ascii=False,indent=2).encode())
    print(f'C84 local probe OK {len(OUT["checks"])}',flush=True)
