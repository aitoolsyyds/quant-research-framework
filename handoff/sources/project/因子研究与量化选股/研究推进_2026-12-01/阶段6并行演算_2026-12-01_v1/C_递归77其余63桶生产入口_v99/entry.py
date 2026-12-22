"""C99 output namespace over the frozen C98 worker."""
from hashlib import sha256
from importlib.util import module_from_spec,spec_from_file_location
from pathlib import Path
import json,os,sys,traceback

HOME=Path(__file__).resolve().parent
C98=HOME.parent/'C_递归77其余63桶排程准备_v98'
C98_SHA='951af83d7e5c5bb04d3fb2798b7abccca8ae8b139d6e02036cd612b35d28e71c'
RELEASE_STATUS='C99_RECURSIVE77_FIXED_SEED_REMAINING_BUCKETS_RELEASED'

def with_failure_receipt(calculate):
    def run(c, root, authority, resume):
        try:
            return calculate(c, root, authority, resume)
        except Exception as exc:
            record=dict(pid=os.getpid(), bucket=c.bucket['bucket'], resume=resume,
                        error=repr(exc), traceback=traceback.format_exc(), authority=authority,
                        scope='bucket stopped; input is not reopened automatically')
            f=root/('checkpoint_recovery_failure.json' if resume else 'run1_failure.json')
            try:
                with f.open('x') as out:
                    json.dump(record,out,ensure_ascii=False,indent=2)
                    out.write('\n');out.flush();os.fsync(out.fileno())
            except OSError:
                traceback.print_exc()
            raise
    return run

def load_worker():
    raw=(C98/'delivery_manifest.json').read_bytes()
    if sha256(raw).hexdigest()!=C98_SHA:
        raise ValueError('C98_MANIFEST')
    manifest=json.loads(raw)['members']
    loaded={}
    for filename in ('basis.py','bucket_run.py','worker.py','batch_plan.json'):
        path=C98/filename
        data=path.read_bytes()
        if {'bytes':len(data),'sha256':sha256(data).hexdigest()}!=manifest[filename]:
            raise ValueError('C98_CODE_OR_PLAN_PIN:'+filename)
        loaded[filename]=data
    for filename,name in (('basis.py','basis'),('bucket_run.py','bucket_run'),('worker.py','_c99_worker')):
        path=C98/filename
        spec=spec_from_file_location(name,path)
        mod=module_from_spec(spec)
        sys.modules[name]=mod
        exec(compile(loaded[filename],str(path),'exec'),vars(mod))
    mod.H=HOME
    mod.ROOT=HOME/'buckets'
    mod.MANIFEST=HOME/'delivery_manifest.json'
    mod.STATUS=RELEASE_STATUS
    mod.real=with_failure_receipt(mod.real)
    return mod

if __name__=='__main__':
    raise SystemExit(load_worker().main())
