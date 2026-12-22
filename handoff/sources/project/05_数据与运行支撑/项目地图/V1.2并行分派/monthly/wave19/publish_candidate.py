"""Publish the receipt repair as a separate, inert version of the paired launcher."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import sys
import tempfile

HERE = Path(__file__).resolve().parent
MONTHLY = HERE.parent
LEGACY = MONTHLY/'wave17'
sys.path.insert(0,str(LEGACY))
from pair_parent import checked, need, pin, read

NAME = 'month-daily-pair-receipt-v2'
DEST = HERE/'installed'/NAME
OLD_RELEASE = '47171d0ef84614739c073fe77f5fa59a6f377cb6a880d6a939b14b594aff2d48'
WAVE18_RESULT = '7a69d521b61a5a5d8dbbf8d7083397d28f9d4eb02cbd0d5cf51627bfe8805e0f'
SCHEMA = 'MONTH_DAILY_PAIR_PARENT_V2_RECEIPT_CANDIDATE'


def replace_once(text, before, after):
    need(text.count(before)==1,'LEGACY_RELOCATION_SOURCE_DRIFT '+before)
    return text.replace(before,after,1)


def final_ref(name, data):
    return {'path':str(DEST/name),'bytes':len(data),'sha256':hashlib.sha256(data).hexdigest()}


def build():
    old_file, wave18_file = LEGACY/'RELEASE.json', MONTHLY/'wave18/RESULT.json'
    old_ref, wave18_ref = pin(old_file), pin(wave18_file)
    need((old_ref['sha256'],wave18_ref['sha256'])==(OLD_RELEASE,WAVE18_RESULT),'VERSION_SOURCE_PIN_DRIFT')
    old, wave18 = read(old_file), read(wave18_file)
    old_src = {name:checked(ref) for name,ref in old['source'].items()}
    parent = old_src['parent'].read_text()
    parent = replace_once(parent, 'MONTHLY = HERE.parent', 'MONTHLY = HERE.parents[2]')
    parent = replace_once(parent, '(HERE/"synthetic") in p.parents', '(HERE.parents[1]/"synthetic") in p.parents')
    parent = replace_once(parent, 'release["schema"] == "MONTH_DAILY_PAIR_PARENT_V1"',
                          f'release["schema"] == "{SCHEMA}" and release["version_path"] == str(HERE)')
    runtime_start = '    _supervisor,identity,available=runtime(release["installed"])'
    parent = replace_once(parent, runtime_start, '    need(args.mode != "real", "CANDIDATE_HAS_NO_PRODUCTION_SLOT")\n'+runtime_start)
    worker_ref = wave18['deliverables']['worker_source_candidate']
    worker = checked(worker_ref).read_text()
    worker = replace_once(worker, 'REAL_LOCK, RELEASE, checked,', 'REAL_LOCK, RELEASE, ROOT, checked,')
    worker = replace_once(worker, 'exact_private=HERE.parents[4]/', 'exact_private=ROOT/')
    worker = replace_once(worker, '    native,identity,_=runtime(release["installed"])',
                          '    need(release.get("formal_slot_issued") is True,"CANDIDATE_HAS_NO_PRODUCTION_SLOT")\n'
                          '    native,identity,_=runtime(release["installed"])')
    files = {'pair_parent.py':parent.encode(), 'month_worker.py':worker.encode(),
             'synthetic_child.py':old_src['synthetic_child'].read_bytes()}
    sources = old['source'] | {k:final_ref(name,files[name]) for k,name in
                               (('parent','pair_parent.py'),('month_worker','month_worker.py'),('synthetic_child','synthetic_child.py'))}
    next_ref = pin(HERE/'NEXT_SCOPE.json')
    nxt = read(checked(next_ref))
    need(nxt['scope']=='month61.33.2014' and not nxt['production_started'],'NEXT_SCOPE_UNEXPECTED')
    for ref in (nxt['node'],nxt['year_readset'],*old['installed'].values()):
        if isinstance(ref,dict):
            checked(ref)
    release = {'schema':SCHEMA,'version_path':str(DEST),'source':sources,'installed':old['installed'],
               'formal_slot_issued':False,'old_release':old_ref,'repair_provenance':wave18_ref,
               'repaired_worker_source':worker_ref,'next_monthly_control':next_ref,
               'mode_scope':['historical audit','isolated synthetic','read-only original receipt replay']}
    files['RELEASE.json'] = (json.dumps(release,ensure_ascii=False,indent=2)+'\n').encode()
    return files


def validate(path, files):
    need(path.is_dir() and not path.is_symlink() and {p.name for p in path.iterdir()}==set(files),'UNKNOWN_OR_PARTIAL_VERSION_DIRECTORY')
    for name, data in files.items():
        p = path/name
        need(p.is_file() and not p.is_symlink() and p.read_bytes()==data,'INSTALLED_BYTES_DRIFT '+name)


def publish(files):
    DEST.parent.mkdir(exist_ok=True)
    need(DEST.parent.resolve()==DEST.parent,'NONCANONICAL_INSTALL_PARENT')
    if os.path.lexists(DEST):
        validate(DEST,files)
        return 'ALREADY_INSTALLED_IDENTICAL'
    stage = Path(tempfile.mkdtemp(prefix=f'.{NAME}.staging-',dir=DEST.parent))
    try:
        for name,data in files.items():
            with (stage/name).open('xb') as output:
                output.write(data)
                output.flush()
                os.fsync(output.fileno())
        validate(stage,files)
        # A canonical complete destination is nonempty and cannot be overwritten by rename.
        # Reserve it exclusively without replacing even an empty destination created by another writer.
        import ctypes
        libc = ctypes.CDLL(None,use_errno=True)
        libc.renamex_np.argtypes = (ctypes.c_char_p,ctypes.c_char_p,ctypes.c_uint)
        libc.renamex_np.restype = ctypes.c_int
        RENAME_EXCL = 0x00000004  # macOS renamex_np flag from sys/stdio.h
        rc = libc.renamex_np(os.fsencode(stage),os.fsencode(DEST),RENAME_EXCL)
        if rc:
            error = ctypes.get_errno()
            if not os.path.lexists(DEST):
                raise OSError(error,os.strerror(error),str(DEST))
            validate(DEST,files)
            return 'ALREADY_INSTALLED_IDENTICAL'
        validate(DEST,files)
        return 'ATOMICALLY_INSTALLED_ISOLATED_CANDIDATE'
    finally:
        if stage.exists():
            shutil.rmtree(stage)


def main():
    files = build()
    action = publish(files)
    release = pin(DEST/'RELEASE.json')
    print(json.dumps({'status':action,'version':NAME,'release':release,'path':str(DEST),
                      'entry':pin(DEST/'pair_parent.py'),'worker':pin(DEST/'month_worker.py'),
                      'production_authority':False},ensure_ascii=False))


if __name__=='__main__':
    try:
        main()
    except (OSError,ValueError,KeyError) as error:
        print(str(error),file=sys.stderr)
        sys.exit(2)
