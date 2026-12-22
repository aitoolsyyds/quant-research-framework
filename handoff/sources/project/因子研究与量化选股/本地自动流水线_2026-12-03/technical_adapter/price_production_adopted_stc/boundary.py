"""Reuse the unchanged, pinned D74 producer from the first revision."""
from hashlib import sha256
from pathlib import Path
import sys
from types import ModuleType

HERE = Path(__file__).resolve().parent
PRIOR = HERE.parent/'price_production_adopted'


def frozen(path, checksum, name):
    raw=path.read_bytes()
    if sha256(raw).hexdigest()!=checksum:
        raise ValueError('FROZEN_SOURCE_CHANGED: '+path.name)
    mod=ModuleType(name)
    mod.__file__=str(path)
    sys.modules[name]=mod
    exec(compile(raw,str(path),'exec'),vars(mod))
    return mod


mask=frozen(PRIOR/'mask_plan.py','c20f4ee35659e32450eac642ba9254e1b93a947fad3b2d4d43679b47bdfca981','mask_plan')
producer=frozen(PRIOR/'production.py','0a8df23ae55b007790f1a04c4f1294d12d4401ab3686e93da7b1c2ffd50beb78','_stc_v2_original_d74_producer')
ADOPTION, TARGETS = mask.ADOPTION, mask.OUT
ADOPTION_SHA, KEY, STAGE, STC_PROFILE = producer.ADOPTION_SHA, producer.KEY, producer.STAGE, producer.STC_PROFILE
REAL_PROFILE, REFERENCE = producer.REAL_PROFILE, producer.REFERENCE
REAL_BOUNDARY, SYNTH_BOUNDARY = producer.REAL_BOUNDARY, producer.SYNTH_BOUNDARY
calculate, digest, frozen_base, require, wire = producer.calculate, producer.digest, producer.frozen_base, producer.require, producer.wire
