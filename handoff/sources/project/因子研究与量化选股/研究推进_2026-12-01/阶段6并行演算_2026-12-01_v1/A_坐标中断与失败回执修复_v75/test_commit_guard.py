"""Replay B66 omissions against the actual A74 validator and corrupt only owned copies."""
from copy import deepcopy
from hashlib import sha256
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

import pyarrow as pa
import pyarrow.parquet as pq

from commit_guard import CommitVerifier, VERSION, wire
from frozen_a73 import A73
from thinrunner import H, A71, Inputs, VERIFIER_SHA, LAUNCHER_SHA, canonical, rss

RUN=H/'run_a75_artificial_v1'
A74=H.parent/'A_首桶提交完整性修复_v74'


def doc(path):
    return json.loads(path.read_bytes())


def put(path,obj):
    path.write_bytes(wire(obj)+b'\n')


def pin(path):
    data=path.read_bytes()
    return dict(path=str(path),bytes=len(data),sha256=sha256(data).hexdigest())


def clone(source,root,part='H1_01'):
    into=root/'committed'/part
    into.mkdir(parents=True)
    physical=root/'native_coordinates'
    physical.mkdir(exist_ok=True)
    c=deepcopy(doc(source/'commit.json'))
    for name,r in c['files'].items():
        t=into/f'{name}.parquet'
        shutil.copyfile(r['path'],t)
        r['path']=str(t)
    for r in c['coordinate_pins']:
        orig=Path(r['path'])
        t=physical/orig.name
        if not t.exists():
            shutil.copyfile(orig,t)
        r['path']=str(t)
        put(t.with_suffix('.json'),r)
    return into,c


def reject(verifier,folder,node,expect,phase='H1'):
    before=(folder/'commit.json').read_bytes()
    try:
        verifier.verify(folder,phase,node)
    except (ValueError,KeyError) as exc:
        assert expect in str(exc), (expect,str(exc))
    else:
        raise AssertionError('BAD_COMMIT_ACCEPTED')
    assert (folder/'commit.json').read_bytes()==before
    return dict(reason=expect,commit_before_after_sha256=sha256(before).hexdigest(),
                path=str(folder/'commit.json'))


def table_mutation(holder,c,kind,operation):
    ref=c['coordinate_pins'][0] if kind=='coordinates' else c['files'][kind]
    path=Path(ref['path'])
    q=pq.read_table(path,use_threads=False)
    pq.write_table(operation(q),path,compression='zstd')
    ref.update(pin(path))
    if kind=='coordinates':
        put(path.with_suffix('.json'),ref)


def launcher_must_fail(root,logname,reason,ph):
    cmd=[sys.executable,'-B','-u',str(H/'thinrunner.py'),'--artificial','--phase',ph,'--run-dir',str(root)]
    r=subprocess.run(cmd,cwd=H,capture_output=True,env=dict(os.environ,OPENBLAS_NUM_THREADS='2',
                           OMP_NUM_THREADS='2',POLARS_MAX_THREADS='2'))
    (H/logname).write_bytes(r.stdout+r.stderr)
    f=next(root.glob('failed_*.json'))
    trace=doc(f)
    assert r.returncode==1 and reason in r.stderr.decode() and reason in trace['traceback']
    assert b'MICROBATCH_COMMITTED' not in r.stdout and not list(root.glob('*_pending_*'))
    assert all(x['role']=='control' for x in trace['read_control_events'])
    return dict(command=cmd,exit=r.returncode,diagnosis=str(f),no_new_output=True,no_pending_compute=True)


def main():
    data=doc(RUN/'synthetic_input/input.json')
    h1=data['plan']['phase_keys']['H1']['microbatches'][0]
    h2=data['plan']['phase_keys']['H2']['microbatches'][0]
    pos=RUN/'committed'/'H1_01'
    good=doc(pos/'commit.json')
    codec=Inputs().import_member('codec',A71,'codec.py')
    scope=good['identity']
    et=lambda:CommitVerifier(codec,data['geometry'],VERIFIER_SHA,LAUNCHER_SHA,'ARTIFICIAL_NATIVE_SHAPE',scope,rss)
    assert et().verify(pos,'H1',h1)==good
    assert et().verify(RUN/'committed'/'H2_01','H2',h2)['keys']==732
    fail=H/'negative_commits_v2'
    fail.mkdir()
    cases=[]
    simple=[
        ('omit_all_files',{'files':{}},'CHECKPOINT_REQUIRED_RESULT_TABLES'),
        ('omit_all_coordinates',{'coordinate_pins':[]},'CHECKPOINT_REQUIRED_NATIVE_COORDINATES'),
        ('claimed_complete_false',{'complete_wire_match':False},'CHECKPOINT_COMPLETION_OR_ORIGIN'),
        ('claimed_wrong_origin',{'result_origin':'REAL'},'CHECKPOINT_COMPLETION_OR_ORIGIN'),
        ('wrong_scope',{'identity':'f'*64},'CHECKPOINT_RUN_IDENTITY_AND_KEY_CLAIM'),
        ('old_schema_version',{'commit_schema_version':'A73'},'CHECKPOINT_VERSION_MISMATCH'),
        ('wrong_build',{'commit_verifier_sha256':'e'*64},'CHECKPOINT_VERSION_MISMATCH'),
        ('wrong_launcher',{'checkpoint_launcher_sha256':'d'*64},'CHECKPOINT_VERSION_MISMATCH'),
        ('wrong_key_claim',{'keys':367},'CHECKPOINT_RUN_IDENTITY_AND_KEY_CLAIM'),
        ('rewritten_plain_commit',{'plain_sha256':'0'*64},'CHECKPOINT_COMPLETE_WIRE'),
    ]
    for name,patch,expected in simple:
        d,c=clone(pos,fail/name)
        c.update(patch)
        put(d/'commit.json',c)
        cases.append(dict(case=name,**reject(et(),d,h1,expected)))
    for name,want in [('omit_one_result','CHECKPOINT_REQUIRED_RESULT_TABLES'),
                      ('absent_sidecar','CHECKPOINT_PATH_NOT_CANONICAL_OR_MISSING'),
                      ('bad_sidecar_bytes','CHECKPOINT_FILE_SHA_OR_STAT'),
                      ('wrong_native_in_valid_resealed_sidecar','CHECKPOINT_COORDINATE_NATIVE_OR_NAMESPACE'),
                      ('wrong_coordinate_receipt','CHECKPOINT_COORDINATE_RECEIPT'),
                      ('resealed_wrong_result_schema','CHECKPOINT_TABLE_SCHEMA:facts'),
                      ('resealed_wrong_fact_count','CHECKPOINT_FACTS_COUNT_AND_NATIVE_AXIS')]:
        d,c=clone(pos,fail/name)
        r=Path(c['coordinate_pins'][0]['path'])
        if name=='omit_one_result':
            del c['files']['states']
        elif name=='absent_sidecar':
            r.rename(r.with_suffix('.retained_missing_fixture'))
        elif name=='bad_sidecar_bytes':
            b=r.read_bytes()
            b=bytes([b[0]^1])+b[1:]
            r.write_bytes(b)
        elif name=='wrong_native_in_valid_resealed_sidecar':
            table_mutation(d,c,'coordinates',lambda t:t.set_column(t.schema.get_field_index('native'),'native',
                                                                  pa.array([800072]*len(t),pa.int64())))
        elif name=='wrong_coordinate_receipt':
            put(r.with_suffix('.json'),dict(c['coordinate_pins'][0],sha256='a'*64))
        elif name=='resealed_wrong_result_schema':
            table_mutation(d,c,'facts',lambda t:t.drop(['source']))
        elif name=='resealed_wrong_fact_count':
            table_mutation(d,c,'facts',lambda t:t.slice(0,len(t)-1))
        put(d/'commit.json',c)
        cases.append(dict(case=name,**reject(et(),d,h1,want)))
    d,c=clone(RUN/'committed'/'H2_01',fail/'omit_one_of_two_natives','H2_01')
    c['coordinate_pins']=c['coordinate_pins'][:1]
    put(d/'commit.json',c)
    cases.append(dict(case='omit_one_of_two_natives',**reject(et(),d,h2,'CHECKPOINT_REQUIRED_NATIVE_COORDINATES','H2')))
    # On-disk A73 legacy positive artifact is read-only and rejected before payload access.
    legacy=A73/'run_artificial_v6'/'committed'/'H1_01'
    verifier=et()
    cases.append(dict(case='valid_legacy_A73_not_resumable_as_A74',
                      **reject(verifier,legacy,h1,'CHECKPOINT_VERSION_MISMATCH')))
    assert verifier.owned_bytes==0
    before_a75=A74/'run_a74_artificial_v2'/'committed'/'H1_01'
    verifier=et()
    cases.append(dict(case='valid_legacy_A74_not_resumable_as_A75',
                      **reject(verifier,before_a75,h1,'CHECKPOINT_VERSION_MISMATCH')))
    assert verifier.owned_bytes==0

    # Actual thin-runner H2 preflight must fail before computing any missing part.
    denied=H/'run_bad_h1_gate_v2'
    d,c=clone(pos,denied)
    c['files']={}
    put(d/'commit.json',c)
    shutil.copytree(RUN/'synthetic_input',denied/'synthetic_input')
    receipt=launcher_must_fail(denied,'negative_actual_H2.log','CHECKPOINT_REQUIRED_RESULT_TABLES','H2')
    assert [p.name for p in (denied/'committed').iterdir()]==['H1_01']
    # On H1 repeat, even a later committed microbatch must be verified before any skip.
    second=H/'run_bad_existing_h1_v2'
    d,c=clone(RUN/'committed'/'H1_02',second,'H1_02')
    c['coordinate_pins']=[]
    put(d/'commit.json',c)
    shutil.copytree(RUN/'synthetic_input',second/'synthetic_input')
    retry=launcher_must_fail(second,'negative_actual_retry.log','CHECKPOINT_REQUIRED_NATIVE_COORDINATES','H1')
    assert not (second/'committed'/'H1_01').exists()
    result=dict(status='A75_NEGATIVE_COMMIT_REGRESSIONS_PASS',pid=os.getpid(),
            version=VERSION,verifier_sha256=VERIFIER_SHA,cases=cases,
            control_flow=dict(h2_gate=receipt,repeat_gate=retry),
            valid_old_A73_compatibility='Frozen readable artifact under old version; A74 intentionally rejects it as a resume checkpoint. No migration or mutation.',
            real_source_or_paid_cache_reads=0,true_factor_calls=0,old_A73_or_B66_mutations=0)
    with (H/'negative_result.json').open('x') as f: json.dump(result,f,ensure_ascii=False,indent=2)
    print(json.dumps(dict(stage=result['status'],pid=result['pid'],negative_cases=len(cases),
                           actual_launcher_rejections=2,actual_source_reads=0)),flush=True)


if __name__=='__main__':
    pa.set_cpu_count(2);pa.set_io_thread_count(2)
    main()
