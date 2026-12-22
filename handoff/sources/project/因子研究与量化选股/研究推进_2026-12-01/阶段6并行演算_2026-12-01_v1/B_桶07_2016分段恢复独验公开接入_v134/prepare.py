"""Freeze the 07/2016 comparison coordinates using only existing controls."""
from hashlib import sha256
import json
import os
from pathlib import Path
import resource
import sys
from types import ModuleType

HERE=Path(__file__).resolve().parent
NUM=HERE.parent
CTL=NUM.parent.parent/'中控'/'新中控接手_2026-12-01'
PRIOR=NUM/'B_A108桶03_2020恢复独验接入_v122'/'compare_recovery.py'
INDEX=dict(path='/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/中控/新中控接手_2026-12-01/A114月度61桶07与09全16年实际演算放行索引_v2.json',bytes=15846,sha256='85727433e26a8ee454fd53c6520c7a85cb215f75581d36388a1a8d461124493f')
PRIOR_PIN=(9030,'08564cd6c89623947838d786e6f70f8e51f2d007192adb42d5bfc2bfcf548ea5')
READY_SHA='a90d719dbbeffd4cef8f44a86b138212400d79b18ecc42492c2b61b209790314'
FULL_SHA='8a8ed0267cf5a6ea5b4fd633a88166afed1530820dbb55f05ea7f78343789c71'
SAMPLE_SHA='722274d0d101f5cc52ec2438a8626b903c0052012433a217ec0d15d99da73c1c'


def pin(path, raw):
    return dict(path=str(path),bytes=len(raw),sha256=sha256(raw).hexdigest())


def put(path,data):
    raw=(json.dumps(data,indent=2,ensure_ascii=False)+'\n').encode()
    with path.open('xb') as f:f.write(raw)
    return pin(path,raw)


class PublicControls:
    def __init__(self):
        self.ledger={}
        self.encoded=0

    def json(self,path,ref):
        allowed_names={'wave_plan.json','EXPECTED_READY.json','prespecified_scope.json','input_receipt.json',
            'oracle_receipt.json','readback_receipt.json','bucket07_2016_plan.json','exit_07_2016.json'}
        exact_extra={NUM/'A_MONTH61余62桶正式排程_v97'/'bucket_07.json',
                     NUM/'D_其余63桶价量共享缓存准备_v74'/'bucket_07_input_v1'/'native_index.json'}
        if (path.resolve()!=path or path.suffix!='.json' or not path.is_relative_to(NUM.parent.parent)
                or not (path.parent==CTL or path in exact_extra or path.name in allowed_names or path.name=='wave_07_09.json')):
            raise ValueError('PUBLIC_CONTROL_ONLY '+str(path))
        if path not in self.ledger:
            if self.encoded+ref['bytes']>64<<20:raise ValueError('CONTROL_READ_CAP')
            raw=path.read_bytes()
            if pin(path,raw)!=ref:raise ValueError('CONTROL_PIN_CHANGED')
            self.ledger[path]=ref,json.loads(raw)
            self.encoded+=len(raw)
        elif self.ledger[path][0]!=ref:
            raise ValueError('CONTROL_PIN_CONFLICT')
        return self.ledger[path][1]


def main():
    source=PRIOR.read_bytes()
    if (len(source),sha256(source).hexdigest())!=PRIOR_PIN:
        raise ValueError('EXACT_FROZEN_B122_COMPARATOR')
    previous=ModuleType('frozen_b122')
    previous.__file__=str(PRIOR)
    exec(compile(source,str(PRIOR),'exec'),vars(previous))
    kernel,code_bytes=previous.original_kernel()
    controls=PublicControls()
    scope=kernel.freeze_inputs(controls,INDEX,7,2016,READY_SHA)
    a=scope['annual']; a_ref=a['release_ref']
    annual=scope['summary']
    expected=(26779,1464,FULL_SHA,SAMPLE_SHA)
    if tuple(annual[x] for x in ('full_keys','sample_keys','full_sha','sample_sha'))!=expected:
        raise ValueError('UNCHANGED_FULL_AND_FROZEN_SAMPLE_AXES')
    exit_path=scope['wave'].parent/'a114_b07_b09_2010_2025/native/exit_07_2016.json'
    exit_ref=dict(path=str(exit_path),bytes=2689,sha256='f1ade34a1d07ea4d5f5d0f0b17db80c4ad1d1a8668aa40e4ce2659dc25cdbf7c')
    failed=controls.json(exit_path,exit_ref)
    if (failed['pid'],failed['exit'],failed['year'],failed['release_sha256'])!=(87546,1,'07_2016',a_ref['sha256']):
        raise ValueError('EXACT_ORIGINAL_FAILURE')
    template=dict(status='PUBLIC_TEMPLATE_ONLY_NO_READ_AUTHORITY',efficacy=False,
        bucket=7,years=[dict(bucket=7,year=2016,job_id=None)],original_wave=INDEX,
        independent_expected_ready_sha256=READY_SHA,original_annual_release=a_ref,
        failure_native_exit=exit_ref,recovery_release=None,completed=None,native_exit=None,inventory=None,
        full_keys=26779,full_keys_sha256=FULL_SHA,sample_keys=1464,sample_keys_sha256=SAMPLE_SHA,
        expected_original_prefix=3538,expected_new_keys=23241,nominal_native_failed_peak_rss_bytes=2202206208,
        recovery_native_process_records=None,frozen_old_producer_exit=1,
        compare_limits=kernel.CAPS,disk_reserve=kernel.RESERVE,threads=2)
    template_ref=put(HERE/'readset_TEMPLATE.json',template)
    receipt=dict(pid=os.getpid(),peak_rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,scope=annual,
        original_annual_release=a_ref,expected_ready=scope['expected'],original_failed_exit=exit_ref,
        public_control_bytes=controls.encoded,control_read_ledger=[x[0] for x in controls.ledger.values()],
        loaded_B108_bytes=code_bytes,template=template_ref,source_body_opens=0,production_body_opens=0,
        sample_values_read=0,effects=False)
    result=put(HERE/'public_preflight.json',receipt)
    print(json.dumps(dict(pid=receipt['pid'],status='PUBLIC_PRECHECK_ONLY',result=result,
                          keys=annual['full_keys'],samples=annual['sample_keys']),ensure_ascii=False),flush=True)


if __name__=='__main__':
    main()
