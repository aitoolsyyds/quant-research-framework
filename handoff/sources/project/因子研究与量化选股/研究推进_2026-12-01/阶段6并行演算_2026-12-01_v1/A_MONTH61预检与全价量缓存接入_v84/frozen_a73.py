"""Load only the pinned frozen A73 controls needed by the A74 launcher."""
from hashlib import sha256
import json
from pathlib import Path
import sys
from types import ModuleType

HERE=Path(__file__).resolve().parent
A73=HERE.parent/'A_首完整桶年共享输入与薄接入_v73'
INPUT_SHA='8305bca727f68bd519950a100f3601ee13b194d96ebf789beb1898094bbb1e29'
THIN_SHA='df9c3a0cfd3dcabfe6315c3eced027c39f61312b498c47016157294d32869545'
ORIGINAL_RUNNER_SHA='0c250d4cde0fb663a692639a9f7a41261e242a9c6a7cd3290cea1ab121232eea'


def checked(path,expected):
    b=path.read_bytes()
    if sha256(b).hexdigest()!=expected:
        raise ValueError('FROZEN_A73_PIN:'+str(path))
    return b


def member_index(manifest,expected):
    return {x['relative_path']:x for x in json.loads(checked(A73/manifest,expected))['files']}


def load_prepare():
    ref=member_index('INPUT_DATA_MANIFEST.json',INPUT_SHA)['prepare_bucket.py']
    p=A73/'prepare_bucket.py'
    mod=ModuleType('prepare_bucket')
    mod.__file__=str(p)
    sys.modules[mod.__name__]=mod
    exec(compile(checked(p,ref['sha256']),str(p),'exec'),vars(mod))
    return ref['sha256']


def fixture_pin():
    return member_index('THIN_CODE_MANIFEST.json',THIN_SHA)['fixture.py']
