"""Validate the configured boundary and failure ledger with synthetic inputs."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
from types import SimpleNamespace

import thinrunner as runner


def read(p):
    return json.loads(p.read_bytes())


def guard_bounds():
    guard=runner.CommitVerifier(SimpleNamespace(SCHEMAS={},VERSION='synthetic'),{},'a'*64,'b'*64,
                                runner.RUNTIME_SHA,'ARTIFICIAL','c'*64,lambda: (3*2**30)//2,runner.RSS_CAP)
    guard.check_rss()
    initial_rss=runner.rss
    try:
        runner.rss=lambda: (3*2**30)//2
        assert runner.local_room()>0
        runner.rss=lambda: runner.RSS_CAP
        guard.rss=runner.rss
        for check,reason in ((runner.local_room,'OUTPUT_PEAK_RSS_CAP'),(guard.check_rss,'CHECKPOINT_RSS_CAP')):
            try:
                check()
            except ValueError as error:
                assert reason in str(error) and '2147483648' in str(error)
            else:
                raise AssertionError(reason)
    finally:
        runner.rss=initial_rss


def injected_main(root):
    write=runner.write_table

    def stop_on_facts(codec,a72,kind,table,target,opts,progress=None):
        if kind=='facts':
            runner.rss=lambda: runner.RSS_CAP
        return write(codec,a72,kind,table,target,opts,progress)

    runner.write_table=stop_on_facts
    sys.argv=['thinrunner.py','--artificial','--phase','baseline','--run-dir',root]
    runner.main()


def main():
    if len(sys.argv)==3 and sys.argv[1]=='inject':
        injected_main(sys.argv[2])
        raise AssertionError('peak injection did not fire')
    assert runner.RSS_CAP==2147483648 and runner.CAP['disk']==8*1024**3 and runner.CAP['threads']==2
    assert runner.CAP['encoded_plus_arrow']==256*1024**2 and runner.OWNED_OUTPUT_CAP==64*1024**2
    guard_bounds()
    outputs=[]
    for name,entry,args,exit_expected in (
        ('normal',runner.H/'thinrunner.py',['--artificial','--phase','baseline','--run-dir',
            str(runner.H/'run_resource_smoke_v1')],0),
        ('injected',Path(__file__),['inject',str(runner.H/'run_resource_fault_v1')],1)):
        command=[sys.executable,'-B','-u',str(entry),*args]
        env=dict(os.environ,OPENBLAS_NUM_THREADS='2',OMP_NUM_THREADS='2',POLARS_MAX_THREADS='2')
        result=subprocess.run(command,cwd=runner.H,capture_output=True,env=env)
        log=runner.H/f'{name}.log'
        log.write_bytes(result.stdout+result.stderr)
        assert result.returncode==exit_expected,result.stderr.decode()
        outputs.append(dict(argv=command,exit=result.returncode,log=str(log)))
        if name=='normal':
            part=next((runner.H/'run_resource_smoke_v1').glob('invocation_baseline_*'))
            receipt=read(part)
            assert receipt['counts']['new_keys']==1220 and receipt['origin']=='ARTIFICIAL_NATIVE_SHAPE'
            assert receipt['runtime_config_sha256']==runner.RUNTIME_SHA and receipt['peak_rss_cap_bytes']==runner.RSS_CAP
            assert receipt['checkpoint_validation_versions']['checkpoint_runtime_config_sha256']==runner.RUNTIME_SHA
        else:
            assert b'OUTPUT_PEAK_RSS_CAP' in result.stderr
            fault=runner.H/'run_resource_fault_v1'
            saved=read(next(fault.glob('failed_baseline_*.json')))
            m=saved['resources_at_failure']
            assert m['peak_rss_bytes']==m['peak_rss_cap_bytes']==2147483648
            assert m['current_rss_bytes'] is None or 0<m['current_rss_bytes']<m['peak_rss_bytes']
            assert m['free_disk_bytes']>m['disk_reserve_bytes']==8*1024**3
            assert m['commit_stage']=='publish_result_table' and m['active_part']=='H1_01' and m['active_table']=='facts'
            assert m['prepared_cache_footer_bytes']>0 and m['prepared_cache_body_bytes']>0
            assert m['decoded_verified_arrow_bytes']>0 and m['completed_control_read_bytes']>0
            assert m['new_keys_committed']==m['checkpoint_owned_read_bytes']==0
            assert not list((fault/'baseline').iterdir())
    document=dict(status='A78_PUBLIC_RESOURCE_RECOVERY_SMOKE_PASS',pid=os.getpid(),tests=outputs,
                  config_sha256=runner.RUNTIME_SHA,launcher_sha256=runner.LAUNCHER_SHA,
                  checkpoint_sha256=runner.VERIFIER_SHA,checkpoint_version=runner.COMMIT_VERSION,
                  synthetic_baseline_pid=receipt['pid'],synthetic_baseline_keys=1220,
                  synthetic_baseline_peak_rss_bytes=receipt['peak_rss_bytes'],
                  injected_peak_rss_is_artificial=True,observed_failure_pid=saved['pid'],
                  observed_failure_resources=m,real_data_opens=0,real_formula_calls=0)
    (runner.H/'artificial_resource_result.json').write_bytes(runner.canonical(document)+b'\n')
    print(json.dumps({k:document[k] for k in ('status','pid','synthetic_baseline_pid','observed_failure_pid')}),flush=True)


if __name__=='__main__':
    main()
