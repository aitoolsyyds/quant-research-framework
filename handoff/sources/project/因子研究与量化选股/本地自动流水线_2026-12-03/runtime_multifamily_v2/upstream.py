"""Pinned imports of the frozen bundle, checkpoint implementations, and scheduler."""
from hashlib import sha256
import importlib.util
from pathlib import Path
import sys

HERE=Path(__file__).resolve().parent
BASE=HERE.parent
V1=BASE/"runtime_multifamily_v1"
STATE=BASE/"runtime/state"
ADAPTERS=BASE/"adapters"
CHECKPOINT=V1/"checkpoint_v1"
OUT=HERE/"outputs"
MOM=BASE/"monthly_other7/real_prepare_v2"
MOM_TASK="mom2cp_201001_real"
OLD_MOM_TASK="mom2_201001_real"
FISCAL_TASK="fiscal162cp.201210.201211"
FISCAL_PERIODS=["201210","201211"]
GC_TASK="program_validation.fiscal_gc.201104.201105.b00"
PRICE_TASK="price265_incremental_948_validation_v2"
ANCHOR="fiscal162.201110.201111"

CODE={
    V1/"bundle.py":"e0b9d64d208a570a5dab0a88fce132f39f47b5077c8ef0d3ec392f3150e24f5d",
    V1/"progress.py":"dc83646186bf6d39698814cbe38c2a66454fcc5cced2ae88ee75de24c1a14c25",
    CHECKPOINT/"checkpoint.py":"2f8e2d89452586d8971b1d900aec3333286f922c9888390dbdf64838306901ce",
    CHECKPOINT/"fiscal_adapter.py":"49f474e288256243a415221ab756894fcc3b2424faedf7946dcb0069d2eca187",
    CHECKPOINT/"mom_adapter.py":"03ece7eb9cb8a0745a4d0b02f9657bbffe8bc97968d0b19cc67813b0a862b0ab",
}


def need(condition,reason):
    if not condition:
        raise ValueError(reason)


def code_pin(path):
    raw=path.read_bytes()
    digest=sha256(raw).hexdigest()
    need(digest==CODE[path],"FROZEN_UPSTREAM_SOURCE_CHANGED "+str(path))
    return {"path":str(path),"bytes":len(raw),"sha256":digest},raw


def module(name,path,extra=None):
    pin,raw=code_pin(path)
    descriptor=importlib.util.spec_from_file_location(name,pin["path"])
    result=importlib.util.module_from_spec(descriptor)
    present=sys.modules.get(name)
    need(present is None or Path(present.__file__)==path,"EXISTING_MODULE_ORIGIN")
    sys.modules[name]=result
    if extra:
        sys.path.insert(0,str(extra))
    try:
        exec(compile(raw,pin["path"],"exec"),result.__dict__)
    finally:
        if extra:
            sys.path.remove(str(extra))
    return result


def bundle_tools():
    return module("_multifamily_v1_bundle_pinned",V1/"bundle.py")


def adapters(kind):
    ck=module("checkpoint",CHECKPOINT/"checkpoint.py")
    adapter=module("_adopt_checkpoint_"+kind,CHECKPOINT/(kind+"_adapter.py"))
    return ck,adapter
