from copy import deepcopy
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory

from compare import digest,wire
from run_compare import Reads,check_idempotent,control_check

H=Path(__file__).resolve().parent


def rejected(fn):
    try:fn()
    except AssertionError:return
    raise AssertionError('Expected actual adapter rejection')


def main():
    with TemporaryDirectory(dir=H) as td:
        root=Path(td)
        run=root/'run'
        run.mkdir()
        outer=root/'manifest.json'
        outer.write_bytes(b'{}')
        part=run/'features.jsonl.gz'
        part.write_bytes(b'public fixture')
        read=Reads(run,outer)
        assert read.read(outer,digest(b'{}'))==b'{}'
        assert read.read(part,dict(bytes=14,sha256=digest(b'public fixture')),'candidate')==b'public fixture'
        rejected(lambda:read.read(part,digest(b'public fixture'),'candidate'))
        rejected(lambda:read.read(outer,digest(b'{}'),'candidate'))
        assert read.total==dict(control=2,candidate=14)
    b=json.loads((H/'binding.json').read_bytes())
    rt,manifest,extra=control_check(b)
    assert len(extra)==3 and not manifest.is_relative_to(rt)
    read=Reads(rt,manifest,extra)
    data={name:read.read(spec['path'],spec) for name,spec in b['idempotent_native'].items()}
    log=data['idempotent_native.log']
    exit_code=data['idempotent_native.exit']
    native=json.loads(data['native_sessions.json'])
    rel=b['adopted_release']
    ident=b['calculation_run_id']
    ok=check_idempotent(log,exit_code,native,ident,rel)
    assert ok==dict(pid=4659,session=14479,exit_code=0,context_calls=0,keys=16287)
    rejected(lambda:control_check(dict(b,candidate_final_manifest=dict(b['candidate_final_manifest'],path=str(H/'other.json')))))
    rejected(lambda:control_check(dict(b,candidate_root=str(H))))
    wrong=deepcopy(b)
    wrong['idempotent_native']['idempotent_native.log']['path']=str(H/'other.log')
    rejected(lambda:control_check(wrong))
    rec=json.loads(log)
    rejected(lambda:check_idempotent(wire(dict(rec,context_calls=1)),exit_code,native,ident,rel))
    rejected(lambda:check_idempotent(wire(dict(rec,run_id='0'*64)),exit_code,native,ident,rel))
    rejected(lambda:check_idempotent(log,b'1\n',native,ident,rel))
    mutated=deepcopy(native)
    mutated['idempotent']['session_id']=123
    rejected(lambda:check_idempotent(log,exit_code,mutated,ident,rel))
    assert read.total['candidate']==0 and read.total['expected']==0
    print(json.dumps(dict(status='PASS_C77_READER_5_AND_A70_ADAPTER_9',pid=os.getpid(),exit_code=0,
                          reader=5,adapter=9,native_evidence=ok,control_bytes=read.total['control'],
                          real_candidate_opens=0)),flush=True)


if __name__=='__main__':main()
