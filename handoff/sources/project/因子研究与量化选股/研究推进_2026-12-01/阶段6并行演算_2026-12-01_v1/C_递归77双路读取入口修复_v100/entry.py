"""Bind the frozen C99 scheduler to a new root and restore two C97 loader imports."""
from hashlib import sha256
from importlib.util import module_from_spec,spec_from_file_location
from pathlib import Path
import json,sys

HOME=Path(__file__).resolve().parent
C99=HOME.parent/'C_递归77其余63桶生产入口_v99'
C99_SHA='d56d0879e3b5dbfdc867204bd5617d910d35cd875341877ba22565e65ea9d60a'
STATUS='C100_RECURSIVE77_FIXED_SEED_REMAINING_BUCKETS_RELEASED'

def load_worker():
    raw=(C99/'delivery_manifest.json').read_bytes()
    if sha256(raw).hexdigest()!=C99_SHA:
        raise ValueError('C99_MANIFEST')
    pin=json.loads(raw)['members']['entry.py']
    p=C99/'entry.py';data=p.read_bytes()
    if (len(data),sha256(data).hexdigest())!=(pin['bytes'],pin['sha256']):
        raise ValueError('C99_ENTRY_PIN')
    spec=spec_from_file_location('_c100_c99',p)
    adapter=module_from_spec(spec)
    sys.modules[spec.name]=adapter
    exec(compile(data,str(p),'exec'),vars(adapter))
    worker=adapter.load_worker()
    runner=sys.modules['bucket_run']
    # The C98 function extraction omitted these original C97 globals.
    runner.Path=Path
    runner.read=sys.modules['basis'].up.read
    worker.H=HOME
    worker.ROOT=HOME/'buckets'
    worker.MANIFEST=HOME/'delivery_manifest.json'
    worker.STATUS=STATUS
    return worker
if __name__=='__main__':
    raise SystemExit(load_worker().main())
