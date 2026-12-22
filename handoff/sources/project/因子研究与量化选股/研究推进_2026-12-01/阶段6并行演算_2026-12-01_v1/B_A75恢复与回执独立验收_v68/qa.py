"""Reuse B67's independent QA with new exact bytes, and inject C84 faults."""
from contextlib import ExitStack
from datetime import date, datetime, timezone
from hashlib import sha256
from importlib.util import module_from_spec,spec_from_file_location
from pathlib import Path
from types import SimpleNamespace
import json
import os
import resource
import selectors
import shutil
import signal
import subprocess
import sys

import pyarrow as pa

H=Path(__file__).resolve().parent
N=H.parent
A=N/'A_坐标中断与失败回执修复_v75'
B67=N/'B_A74提交完整性独立复验_v67'
A75_MANIFEST='650556c22b4ef34215ed9c2da7c7202c6a0cc838c70f6d6054c2a56598275062'
B67_MANIFEST='6400c9a70d833020651616c32136287ed742037b2760a2178b7004b2ade9b17b'
CONTROL={
'A75_EXECUTION_CONTRACT.json':(1856,'1efdd12271f65b9f2474aaeb0695f92e534433fe60d0d0424a04fcf90b70dddc'),
'execution_receipt.json':(6291,'fd1f8cd1a01c8f14bb9f5272a3569d49c78bebbc66298c54962933b2a66d4581')
}
VERIFIER='74db390804b63ea87801abf18edb460c1de1b9b060500960d82b7671b19b0696'
LAUNCHER='e8c63db6cdd9bddde2cee4a516db67bf9f3503de5176b08bf48f95009af5bafa'


def sha(b):return sha256(b).hexdigest()

def wire(v):return json.dumps(v,sort_keys=True,ensure_ascii=False,separators=(',',':'),allow_nan=False).encode()


def prior_module():
    m=(B67/'delivery_manifest.json').read_bytes()
    assert sha(m)==B67_MANIFEST
    pins={x['relative_path']:x for x in json.loads(m)['files']}
    for n in ('qa.py','A75_REPLAY_PLAN.json'):
        b=(B67/n).read_bytes()
        assert sha(b)==pins[n]['sha256'] and len(b)==pins[n]['bytes']
    p=B67/'qa.py'
    spec=spec_from_file_location('_b68_b67_previous_independent_qa',p)
    module=module_from_spec(spec)
    sys.modules[spec.name]=module
    exec(compile(p.read_bytes(),str(p),'exec'),vars(module))
    module.H=H
    module.A=A
    module.GUARD=VERIFIER
    return module


def before_run(q):
    raw=q.read(A/'delivery_manifest.json')
    assert len(raw)==152505 and sha(raw)==A75_MANIFEST
    mf=json.loads(raw)
    assert mf['member_count']==len(mf['files'])==334 and mf['real_release'] is False
    refs={r['relative_path']:r for r in mf['files']}
    for name,r in refs.items():
        p=A/name
        assert p.is_relative_to(A) and p.resolve()==p and str(p)==r['path']
        raw=q.read(p)
        assert (len(raw),sha(raw))==(r['bytes'],r['sha256'])
        if name in CONTROL:assert (len(raw),sha(raw))==CONTROL[name]
    for name in ('thinrunner.py','commit_guard.py','frozen_a73.py'):
        b=q.read(A/name)
        assert sha(b)==refs[name]['sha256']
        with (H/name).open('xb') as f:f.write(b)
    assert sha((H/'thinrunner.py').read_bytes())==LAUNCHER
    assert sha((H/'commit_guard.py').read_bytes())==VERIFIER
    q.mark('A75_334_artificial_or_code_members_exact',detail=mf['total_bytes'])
    old=q.read(q.OLD/'FINDING_READY.json')
    assert sha(old)==q.B66_FINDINGS
    old=json.loads(old)
    for ref in old['mutated_artificial_commit_pins']:assert q.exact_pin(Path(ref['path']))==ref
    return old


def identity(q,thin,fixture,raw,rx):
    module=rx.import_member('_b68_approved_engine_for_identity',thin.A69,'supply.py')
    engine=module.Engine(rx,'ARTIFICIAL_NATIVE_SHAPE')
    code=dict(a75_launcher=LAUNCHER,a74_commit_version='A75_COMPLETE_NATIVE_MICROBATCH_CHECKPOINT_V2',
               a74_commit_verifier=VERIFIER,a73_prepare=thin.PREPARE_SHA,a73_input_manifest=thin.INPUT_SHA,
               a73_thin_manifest=thin.THIN_SHA,a73_original_thinrunner=thin.ORIGINAL_RUNNER_SHA)
    scope=fixture['plan']['exact_scope']
    def calculate(c):
        return sha(wire(dict(profile=thin.PROFILE,calculation=engine.bindings,parent={'public_fixture':sha(raw)},
                             codes=c,axis=scope['canonical_keys_sha256'],target_key_count=scope['keys'])))
    a=calculate(code)
    assert a!=calculate(dict(code,a75_launcher='0'*64))
    return a,calculate(dict(code,a74_commit_verifier='0'*64)),code


class Compatible:
    """Reuse B67's local probes without mutating candidate code or commit bytes."""
    def __init__(self,thin):self.thin=thin
    def __getattr__(self,name):return getattr(self.thin,name)
    def CommitVerifier(self,codec,geo,guard,origin,digest,rss):
        return self.thin.CommitVerifier(codec,geo,guard,LAUNCHER,origin,digest,rss)


def cut_process(q):
    target=H/'run_B68_orphan_kill'
    command=[sys.executable,'-B','-u',str(H/'fault_child.py'),str(target)]
    with subprocess.Popen(command,cwd=H,stdout=subprocess.PIPE,stderr=subprocess.PIPE,bufsize=0,
        env=dict(os.environ,OMP_NUM_THREADS='2',OPENBLAS_NUM_THREADS='2',POLARS_MAX_THREADS='2')) as p:
        event=None
        lines=[]
        try:
            with selectors.DefaultSelector() as sel:
                sel.register(p.stdout,selectors.EVENT_READ)
                for _ in range(6):
                    assert sel.select(24),'fault child never reached exact sidecar boundary'
                    line=p.stdout.readline()
                    assert line,'fault child ended before the marker'
                    lines.append(line)
                    item=json.loads(line)
                    if item.get('marker'):
                        event=item
                        break
            assert event and event['pid']==p.pid and event['origin']=='ARTIFICIAL_NATIVE_SHAPE'
            marker=Path(event['marker'])
            part=marker.with_suffix('.parquet')
            assert marker.parent==target/'native_coordinates' and not marker.exists() and part.is_file()
            inode=part.stat().st_ino
            mtime=part.stat().st_mtime_ns
            original=q.exact_pin(part)
            assert not list((target/'committed').iterdir())
            p.kill()
            out,err=p.communicate(timeout=10)
            assert p.returncode==-signal.SIGKILL
        finally:
            if p.poll() is None:
                p.kill()
                p.communicate(timeout=10)
        (H/'native_sidecar_sigkill.log').write_bytes(b''.join(lines)+out+err)
        q.PROCESSES.append(dict(pid=p.pid,exit=p.returncode,label='forced_sidecar_sigkill',argv=command))
    resumed=q.run(target,'H1','native_sidecar_resumed')
    after=q.exact_pin(part)
    q.mark('actual_sigkill_adopts_exact_same_sidecar_inode_mtime_and_bytes',
        original==after==q.doc(marker) and part.stat().st_ino==inode and part.stat().st_mtime_ns==mtime,
        {'sidecar':original,'orig_ino':inode,'orig_mtime_ns':mtime})
    q.mark('orphan_H1_recovers_full_intended_488_keys',resumed['counts']['new_keys']==488 and
           len(list((target/'committed').iterdir()))==2 and not list(target.glob('failed_*')))
    return part


def coordinate_rejections(q,thin,c,from_part):
    root=H/'coordinate_negative'
    root.mkdir()
    native=int(from_part.stem)
    t=pa.table({
        'source_namespace_id':pa.array([1],type=pa.uint8()),
        'carrier_physical_ordinal':pa.array([7],type=pa.int64()),
        'source_row_id':pa.array([19],type=pa.int64()),
        'native_security_id':pa.array([native],type=pa.int64()),
        'date':pa.array([date(2010,1,29)],type=pa.date32()),
        'assumed_available_at':pa.array([datetime(2010,2,1,21,tzinfo=timezone.utc)],type=pa.timestamp('ns',tz='UTC'))
    })
    for name,change,expected in [
        ('wrong_native_input',t.set_column(3,'native_security_id',pa.array([native+64],type=pa.int64())),
                             'EXACT_NATIVE_COORDINATE_OWNER'),
        ('non_equivalent_valid_orphan',t,'NATIVE_SHARED_COORDINATES_CHANGED'),
        ('invalid_parquet_orphan',t,'Parquet magic bytes')
    ]:
        holder=root/name
        holder.mkdir()
        part=holder/f'{native}.parquet'
        if 'invalid' in name:
            part.write_bytes(b'ARTIFICIAL_MISSING_PARQUET_FOOTER_FOR_REJECTION')
        else:
            shutil.copyfile(from_part,part)
        prior=q.exact_pin(part)
        local=thin.LocalCodec.__new__(thin.LocalCodec)
        local.codec=c
        local.dir=holder
        local.a72=SimpleNamespace(exact_table=lambda x,y:x.equals(y,check_metadata=True))
        local.opts={}
        try:
            local.sidecar(native,change)
        except (ValueError,pa.ArrowInvalid) as error:
            q.mark(name+'_not_adopted',expected in str(error) and q.exact_pin(part)==prior
                   and not part.with_suffix('.json').exists(),str(error))
        else:
            raise AssertionError(name)


def budget_and_close(q,thin):
    d=H/'failure_budget'
    d.mkdir()
    baseline=(thin.H,thin.OWNED_OUTPUT_CAP,thin.FAILURE_RESERVE)
    thin.H,thin.OWNED_OUTPUT_CAP,thin.FAILURE_RESERVE=d,128*1024,16*1024
    (d/'artificial_normal_bulk.bin').write_bytes(b'0'*(112*1024))
    try:
        try:
            with thin.record_run_failure(d,'H1',False,[]):
                thin.save(d/'ordinary.json',{'attempt':'artificial'})
        except ValueError as e:
            q.mark('normal_cap_exhausted_preserves_original_and_stores_small_diagnostic',
                   str(e)=='A75_NORMAL_OUTPUT_CAP' and not getattr(e,'__notes__',[]))
        else:
            raise AssertionError('ordinary write passed exhausted cap')
        receipts=list(d.glob('failed_H1_*.json'))
        assert len(receipts)==1 and not (d/'ordinary.json').exists()
        first=q.exact_pin(receipts[0])
        value=q.doc(receipts[0])
        q.mark('failure_receipt_within_both_caps',0<first['bytes']<=16*1024<=1024*1024 and
               thin.owned_bytes()<=128*1024 and value['failure_type']=='ValueError'
               and 'A75_NORMAL_OUTPUT_CAP' in value['traceback'],first)
        thin.FAILURE_RESERVE=first['bytes']
        original=OSError('B68 original input-read error')
        class FailedClose:
            def close(self):raise RuntimeError('B68 secondary close error')
        try:
            with thin.record_run_failure(d,'H2',False,[]), ExitStack() as resources:
                resources.callback(thin.close_cache,FailedClose())
                raise original
        except OSError as e:
            q.mark('exhausted_diagnostic_and_close_error_preserve_first_exception',
                   e is original and any('A75_FAILURE_RECEIPT_RESERVE_CAP' in n for n in e.__notes__)
                   and any('B68 secondary close error' in n for n in e.__notes__),
                   {'type':type(e).__name__,'str':str(e),'notes':e.__notes__})
        else:
            raise AssertionError('normal exit after failed finish')
        q.mark('exhausted_diagnostic_explicitly_has_no_new_file',
               list(d.glob('failed_*.json'))==receipts and q.exact_pin(receipts[0])==first)
        # Positive close-only handling: the sole error remains a failure.
        try:
            thin.close_cache(FailedClose())
        except RuntimeError as e:
            q.mark('close_only_failure_not_silently_swallowed','B68 secondary close error' in str(e))
        else:
            raise AssertionError('close-only failure hidden')
    finally:
        thin.H,thin.OWNED_OUTPUT_CAP,thin.FAILURE_RESERVE=baseline


def main():
    print('B68 PID',os.getpid(),flush=True)
    q=prior_module()
    old=before_run(q)
    import thinrunner as candidate
    thin=Compatible(candidate)
    q.expected_identity=lambda *args:identity(q,*args)
    root,model,codec,actual= q.positive(thin)
    q.negatives(thin,root,model,codec,actual,old)
    part=cut_process(q)
    coordinate_rejections(q,candidate,codec,part)
    budget_and_close(q,candidate)
    peak=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)
    assert peak<1<<30
    q.save(H/'qa_result.json',dict(status='A75_ARTIFICIAL_INDEPENDENT_TECHNICAL_PASS_REAL_H1_NOT_RUN',
         pid=os.getpid(),checks=q.CHECKS,commands=q.PROCESSES,peak_rss_bytes=peak,
         read_accounting=dict(q.READ),manifest=A75_MANIFEST,guard=VERIFIER,launcher=LAUNCHER,
         true_cache_reads=0,actual_result_reads=0,old_A70_opens=0,efficacy=0))
    print('B68 ARTIFICIAL_PASS',len(q.CHECKS),'checks',len(q.PROCESSES),'child processes',flush=True)

if __name__=='__main__':main()
