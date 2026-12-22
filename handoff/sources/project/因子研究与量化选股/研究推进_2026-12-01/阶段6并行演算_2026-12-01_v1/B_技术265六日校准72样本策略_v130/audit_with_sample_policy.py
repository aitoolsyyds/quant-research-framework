"""Bind a frozen sample scope to the unchanged B129 C127 audit."""
import argparse
import csv
import gzip
from hashlib import sha256
import json
from pathlib import Path
import sys
from types import ModuleType

from sample_policy import ANCHOR, EXTENDED, request_keys, select

HERE=Path(__file__).resolve().parent
NUM=HERE.parent
B129=NUM/'B_技术265六日校准独立验收准备_v129'
CTL=NUM.parent.parent/'中控'/'新中控接手_2026-12-01'
READY=dict(path=str(B129/'CODE_READY.json'),bytes=975,
           sha256='d0b3506ce084e6f2b65d3b8cb2a27eadd6cdf5178088a26c5d49ff5693e46cba')
OLD_MANIFEST_SHA='9025e683f60707bd53c5fb822c7b56492efc64fa89b13b9696d3954bc31bc046'
MAX_CONTROL=4<<20


def pin(path,raw):
    return dict(path=str(path),bytes=len(raw),sha256=sha256(raw).hexdigest())


def read(ref,path):
    if ref['path']!=str(path) or path.resolve()!=path or not 0<ref['bytes']<=MAX_CONTROL or path.stat().st_size!=ref['bytes']:
        raise ValueError('B130_CANONICAL_CONTROL_MEMBER')
    raw=path.read_bytes()
    if pin(path,raw)!=ref:
        raise ValueError('B130_CONTROL_HASH')
    return raw


def original_audit():
    ready=json.loads(read(READY,B129/'CODE_READY.json'))
    manifest_ref=ready['manifest']
    if manifest_ref['sha256']!=OLD_MANIFEST_SHA:
        raise ValueError('B130_EXACT_BASE_AUDIT_MANIFEST')
    manifest=json.loads(read(manifest_ref,B129/'delivery_manifest.json'))
    modules={}
    for file,name in [('independent_core.py','independent_core'),('audit_c127.py','b129_audit_private')]:
        source=B129/file
        raw=read(manifest['members'][file],source)
        mod=ModuleType(name); mod.__file__=str(source)
        previous=sys.modules.get('independent_core')
        if modules:
            sys.modules['independent_core']=modules['independent_core']
        try:
            exec(compile(raw,str(source),'exec'),vars(mod))
        finally:
            if previous is not None:
                sys.modules['independent_core']=previous
            else:
                sys.modules.pop('independent_core',None)
        modules[name]=mod
    return modules['b129_audit_private']


def policy_for(base,plan,calendar):
    original=base.setup(plan,calendar)
    chosen={mode:request_keys(select(plan,original[-1],mode)) for mode in (ANCHOR,EXTENDED)}
    return dict(name='C127_B130_PRESPECIFIED_NATIVE_OBSERVATION_COVERAGE_V1',default=EXTENDED,
                base_ready=READY,readset=base.READSET,samples=chosen,
                expected_sample_keys={ANCHOR:24,EXTENDED:72},
                tolerance=dict(absolute='1e-12',relative='1e-12',combine='additive'),
                effects=False)


def bind(base,frozen,mode):
    raw_setup=base.setup
    def scoped_setup(plan,calendar):
        original=raw_setup(plan,calendar)
        samples=select(plan,original[-1],mode)
        if request_keys(samples)!=frozen['samples'][mode] or len(samples)*3!=frozen['expected_sample_keys'][mode]:
            raise ValueError('B130_EXACT_FROZEN_COORDINATES')
        return (*original[:-1],samples)
    base.setup=scoped_setup


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('release',type=Path)
    parser.add_argument('sha256')
    args=parser.parse_args()
    path=args.release
    if path.parent!=CTL:
        raise ValueError('B130_CONTROLLER_RELEASE_ROOT')
    release=json.loads(read(dict(path=str(path),bytes=path.stat().st_size,sha256=args.sha256),path))
    if release['audit_code_ready']!=READY or release['effects'] is not False:
        raise ValueError('B130_EXACT_BASE_RELEASE')
    extension=json.loads(read(release['audit_extension_ready'],HERE/'CODE_READY.json'))
    manifest=json.loads(read(extension['manifest'],HERE/'delivery_manifest.json'))
    for name in ('sample_policy.py','audit_with_sample_policy.py'):
        read(manifest['members'][name],HERE/name)
    if release['sample_policy']!=extension['policy']:
        raise ValueError('B130_EXACT_POLICY_PIN')
    frozen=json.loads(read(extension['policy'],HERE/'SAMPLE_POLICY.json'))
    mode=release.get('sample_mode',EXTENDED)
    if mode not in {ANCHOR,EXTENDED} or frozen['default']!=EXTENDED or release['readset']!=frozen['readset']:
        raise ValueError('B130_EXACT_MODE_AND_READSET')
    base=original_audit()
    bind(base,frozen,mode)
    print(json.dumps(dict(audit_extension=release['audit_extension_ready'],sample_policy=extension['policy'],
                          sample_mode=mode,expected_both_buckets=frozen['expected_sample_keys'][mode])),flush=True)
    base.main()


if __name__=='__main__':
    main()
